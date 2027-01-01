// Copyright 2021 - 2022 Matrix Origin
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
	"context"
	"crypto/sha256"
	"fmt"
	"iter"
	"path"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/objectkey"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/externalwrite"
	sqldatastream "github.com/matrixorigin/matrixone/pkg/sql/datastream"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/foreignext"
	"github.com/matrixorigin/matrixone/pkg/sql/foreigntvf"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlkafka "github.com/matrixorigin/matrixone/pkg/sql/kafka"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/stage"
)

func getViewSecurityTypeFromContext(ctx CompilerContext) string {
	securityType := ""
	val, err := ctx.ResolveVariable("view_security_type", true, false)
	if err == nil {
		if s, ok := val.(string); ok {
			securityType = s
		}
	}
	securityType = strings.TrimSpace(strings.ToUpper(securityType))
	if securityType == "INVOKER" {
		return "INVOKER"
	}
	// Default to DEFINER to match SQL SECURITY behavior.
	return "DEFINER"
}

func parserSQLModeFromContext(ctx CompilerContext) *string {
	sqlMode := ""
	val, err := ctx.ResolveVariable("sql_mode", true, false)
	if err == nil {
		if s, ok := val.(string); ok {
			sqlMode = mysql.SessionSQLModeForParser(s)
		}
	}
	return &sqlMode
}

func canonicalCreateTableSQL(stmt *tree.CreateTable) string {
	fmtCtx := tree.NewFmtCtx(
		dialect.MYSQL,
		tree.WithQuoteIdentifier(),
		tree.WithSingleQuoteString(),
	)
	stmt.Format(fmtCtx)
	// CreateTable.Format does not include ClusterByOption, but rel_createsql is
	// also consumed when a table is recreated on another node.
	if stmt.ClusterByOption != nil {
		fmtCtx.WriteString(" cluster by (")
		for i, col := range stmt.ClusterByOption.ColumnList {
			if i > 0 {
				fmtCtx.WriteString(", ")
			}
			col.Format(fmtCtx)
		}
		fmtCtx.WriteByte(')')
	}
	return fmtCtx.String()
}

// createTableSQLForCatalog preserves the historical rel_createsql contract for
// a single-statement request, including comments, constraint names, and exact
// formatting consumed by SHOW CREATE TABLE. For a multi-statement COM_QUERY,
// GetRootSql contains the whole request and cannot identify the row's creating
// statement, so persist this statement's canonical AST instead.
func createTableSQLForCatalog(ctx CompilerContext, stmt *tree.CreateTable) string {
	// Partition metadata is parsed again by ALTER TABLE ADD PARTITION. Keep it
	// independent of the creating session's SQL mode, even when the request
	// contains only this statement.
	if stmt.PartitionOption != nil {
		return canonicalCreateTableSQL(stmt)
	}

	rootSQL := ctx.GetRootSql()
	if rootSQL != "" {
		sqlMode := parserSQLModeFromContext(ctx)
		statements, err := parsers.ParseWithSQLMode(
			ctx.GetContext(), dialect.MYSQL, rootSQL, 1, *sqlMode,
		)
		if err == nil {
			defer func() {
				for _, statement := range statements {
					statement.Free()
				}
			}()
			if len(statements) == 1 {
				// CREATE TABLE ... LIKE is expanded before this helper runs. Persist
				// that current schema instead of lossy lineage SQL so new catalogs do
				// not need source-table recovery after another upgrade.
				if create, ok := statements[0].(*tree.CreateTable); ok && create.IsAsLike {
					return canonicalCreateTableSQL(stmt)
				}
				return rootSQL
			}
		}
	}
	return canonicalCreateTableSQL(stmt)
}

// validateViewDefinitionPlugins asks every registered index plugin to vet the optimized
// plan of a view's defining SELECT before it is persisted.
//
// View DDL is the one statement that STORES a query without running it, so anything an
// algorithm cannot execute commits silently and only surfaces when someone selects from
// the view. Today only the fulltext family refuses anything: MATCH() AGAINST() binds to a
// placeholder with no implementation, so a definition no FULLTEXT index can serve is
// unrunnable rather than merely slow. Vector plugins return nil -- their distance
// functions are real kernels, so a plan that misses the index still executes as a
// brute-force scan.
//
// Plugins are consulted in a stable order so that a definition offending more than one
// reports the same error every time.
//
// This must run on the OPTIMIZED plan, which is why it is not part of the validate hook
// passed into the bind: that hook fires before createQuery, where an index rewrite has not
// yet had its chance and every candidate expression still looks unresolved.
// indexRewritesDisabled uses the same effective session and statement hints as the
// optimizer. A later applyIndices=0 must undo an earlier applyIndices=1.
func indexRewritesDisabled(ctx CompilerContext) bool {
	if ctx == nil {
		return false
	}
	builder := &QueryBuilder{compCtx: ctx}
	builder.parseOptimizeHints()
	return builder.optimizerHints != nil && builder.optimizerHints.applyIndices != 0
}

func validateViewDefinitionPlugins(ctx CompilerContext, query *plan.Query) error {
	if query == nil {
		return nil
	}
	// Every plugin's answer is inferred from whether its rewrite fired, so the inference is
	// only valid when rewrites were allowed to run at all. The session optimizer_hints knob
	// can switch applyIndices off wholesale (apply_indices.go), leaving every placeholder in
	// place regardless of the catalog -- under `set session optimizer_hints = 'applyIndices=1'`
	// this would refuse EVERY fulltext view in that session, including ones with a perfectly
	// good index. A diagnostic knob must not
	// silently turn into a DDL policy, so skip validation entirely while it is set: being
	// permissive costs an unrunnable view, being wrong here costs working ones.
	if indexRewritesDisabled(ctx) {
		return nil
	}
	plugins := indexplugin.All()
	sort.Slice(plugins, func(i, j int) bool { return plugins[i].Algo() < plugins[j].Algo() })
	for _, p := range plugins {
		hooks := p.Plan()
		if hooks == nil {
			continue
		}
		if err := hooks.ValidateViewDefinition(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

// viewColumnInference is the common output of View authoring and description.
// It owns its columns; definition publication is deliberately a separate step.
type viewColumnInference struct {
	headings            []string
	columns             []*plan.ColDef
	provenance          []OutputColumnProvenance
	dependencies        []ViewDependency
	requiredProtocol    int64
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs
}

// Restore checks temporary sources like CREATE, but must retain the stored
// projection order when expanding stars.
type restoredUsingOrderKey struct{}

func inferViewColumns(
	ctx CompilerContext,
	stmt *tree.Select,
	colNames tree.IdentifierList,
	viewDatabase string,
	viewName string,
	forAuthoring bool,
) (*viewColumnInference, error) {
	stored, hasStoredDefinition := ctx.(*viewRegenerationContext)
	{
		previous := ctx.GetContext()
		if hasStoredDefinition {
			// The scoped getter above advertises the authored-generation ambient;
			// the publish/restore pair must save and restore the UNDERLYING
			// owner's exact context object instead.
			previous = stored.CompilerContext.GetContext()
		}
		binding := function.WithPersistedRadixBinding(previous, hasStoredDefinition && !stored.radixMagnitude)
		if hasStoredDefinition {
			binding = function.WithPersistedPowerBinding(binding, !stored.powerNullOnNonFinite)
			// The definition's own generation preserves its binding ambient:
			// the restored released-definition metadata and the released legacy
			// masked-CTE scope compose into this PUBLISHED inference binding,
			// so the caller's own context below and the publish/restore pair
			// keep their exact identity.
			if stored.restoredLegacy.definition != "" {
				binding = context.WithValue(binding, restoredViewDefinitionKey{}, stored.restoredLegacy)
			}
			if stored.legacyCTEScope {
				binding = defines.WithLegacyViewCTEScope(binding)
			}
		}
		if !forAuthoring {
			// Description and regeneration resolve names in the stored view.
			// Authoring, including restore-owned CREATE, checks temporary sources.
			binding = defines.WithPersistentViewBinding(binding)
		} else if hasStoredDefinition {
			binding = context.WithValue(binding, restoredUsingOrderKey{}, true)
		}
		ctx.SetContext(binding)
		defer ctx.SetContext(previous)
	}
	dependencyCapture := newViewDependencyCaptureContext(ctx)
	dependencyCapture.metadataBudget = !forAuthoring
	ctx = dependencyCapture
	// The optimizer may constant-fold a protocol-sensitive function out of a
	// persisted view. Keep the requirement observed on the bound plan so the
	// catalog marker cannot depend on whether that fold happened to run.
	var preOptimizeViewRequiredProtocol int64
	validate := func(query *Query) error {
		for _, node := range query.Nodes {
			if node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil {
				continue
			}
			if !node.TableDef.IsTemporary && node.TableDef.TableType != catalog.SystemTemporaryTable {
				continue
			}

			tableName := node.TableDef.OriginalName
			if tableName == "" {
				tableName = node.TableDef.Name
			}
			return moerr.NewViewSelectTmpTable(ctx.GetContext(), tableName)
		}
		requiredProtocol, err := RequiredPersistedExpressionProtocolVersion(query)
		if err != nil {
			return err
		}
		if requiredProtocol > preOptimizeViewRequiredProtocol {
			preOptimizeViewRequiredProtocol = requiredProtocol
		}
		return nil
	}

	// check view statement
	var stmtPlan *Plan
	var outputColumnProvenance []OutputColumnProvenance
	var expandedSelectLists map[*tree.SelectClause]tree.SelectExprs
	captureColumnTypes := func(bindCtx *BindContext) {
		if bindCtx.persistedExpressionProtocolRequirement != nil &&
			*bindCtx.persistedExpressionProtocolRequirement > preOptimizeViewRequiredProtocol {
			preOptimizeViewRequiredProtocol = *bindCtx.persistedExpressionProtocolRequirement
		}
		outputColumnProvenance = make([]OutputColumnProvenance, len(bindCtx.headings))
		for i := range outputColumnProvenance {
			outputColumnProvenance[i] = bindCtx.outputColumnProvenanceForProject(int32(i))
		}
		expandedSelectLists = bindCtx.expandedSelectLists
	}
	var err error
	// Bind the COMPLETE defining select: a WITH attached to the enclosing
	// source node carries the view's own lexical scope, so unwrapping a
	// top-level ParenSelect before binding would drop it and let a
	// same-name physical table silently take over (or the CTE vanish
	// when no homonym exists).
	// A marker-free restored definition follows the released CREATE inference
	// boundary generally: the immediate parenthesized child becomes the
	// schema/dependency inference input in every paren-form shape, exactly as
	// the released genViewTableDef case arm binds it. Only this inference
	// input changes: every other consumer of the authored stmt below keeps the
	// complete defining select.
	inferenceInput := restoredLegacyInnerWindowInferenceInput(ctx, viewDatabase, viewName, stmt)
	stmtPlan, err = bindAndOptimizeSelectQueryWithValidatorAndCapture(
		plan.Query_SELECT, ctx, inferenceInput, false, true, validate, captureColumnTypes, true,
		objectkey.Encode(viewDatabase, viewName), zeroScalarValidateOnly, nil, false, nil)
	if err != nil {
		return nil, err
	}

	query := stmtPlan.GetQuery()
	if err = ValidateUnresolvedIndexHints(ctx.GetContext(), query); err != nil {
		return nil, err
	}
	// Must run on the OPTIMIZED plan, which is why it is not part of the validate hook
	// above: that hook fires before createQuery, where every MATCH is still an unresolved
	// function whether or not an index exists.
	if err = validateViewDefinitionPlugins(ctx, query); err != nil {
		return nil, err
	}
	viewRequiredProtocol, err := RequiredPersistedIPFunctionProtocolVersion(query)
	if err != nil {
		return nil, err
	}
	if preOptimizeViewRequiredProtocol > viewRequiredProtocol {
		viewRequiredProtocol = preOptimizeViewRequiredProtocol
	}
	if viewRequiredProtocol > 0 {
		if forAuthoring {
			err = RequirePersistedProtocolVersionForAuthoring(
				ctx.GetContext(), ctx.GetProcess(), viewRequiredProtocol)
		} else {
			err = RequirePersistedProtocolVersion(
				ctx.GetContext(), ctx.GetProcess(), viewRequiredProtocol)
		}
		if err != nil {
			return nil, err
		}
	}
	projectList := query.Nodes[query.Steps[query.MainOutputStep()]].ProjectList
	if len(colNames) > 0 && len(colNames) != len(projectList) {
		return nil, moerr.NewViewWrongList(ctx.GetContext())
	}
	cols := make([]*plan.ColDef, len(projectList))
	var integerValues []function.IntegerLogicalPrecision
	if query.IntegerPrecision != nil {
		integerValues = evaluateIntegerPrecision(query.IntegerPrecision)
	}

	for idx, expr := range projectList {
		name := query.Headings[idx]
		originName := ""
		if len(colNames) > 0 {
			originName = string(colNames[idx])
			name = originName
		}
		if forAuthoring {
			if err := validateIdentifier(ctx.GetContext(), name); err != nil {
				return nil, err
			}
		}
		typ := &expr.Typ
		if idx < len(outputColumnProvenance) {
			if sourceType := mysqlSpecialTypeFromProvenance(outputColumnProvenance[idx]); sourceType != nil {
				typ = sourceType
			}
		}
		if idx < len(outputColumnProvenance) {
			narrowed := decimalDivSchemaType(*typ, outputColumnProvenance[idx])
			typ = &narrowed
		}
		if g := query.IntegerPrecision; g != nil && idx < len(g.Outputs) {
			adjusted := integerSchemaType(*typ, g, g.Outputs[idx], true, integerValues)
			typ = &adjusted
		}
		defaultDef := &plan.Default{NullAbility: !expr.Typ.NotNullable}
		if idx < len(outputColumnProvenance) {
			provenance := outputColumnProvenance[idx]
			if provenance.State == ProvenanceSingleSource && provenance.Source != nil &&
				provenance.Source.Metadata.Default != nil {
				defaultDef = DeepCopyDefault(provenance.Source.Metadata.Default)
				defaultDef.NullAbility = !expr.Typ.NotNullable
			}
		}
		cols[idx] = &plan.ColDef{
			Name:       strings.ToLower(name),
			OriginName: originName,
			Alg:        plan.CompressType_Lz4,
			Typ:        *typ,
			Default:    defaultDef,
		}
	}
	return &viewColumnInference{
		headings:            query.Headings,
		columns:             cols,
		provenance:          outputColumnProvenance,
		dependencies:        dependencyCapture.dependencies(),
		requiredProtocol:    viewRequiredProtocol,
		expandedSelectLists: expandedSelectLists,
	}, nil
}

var currentCTEScopeProtocolInstance = currentCTEScopeProtocol

func genViewTableDef(
	ctx CompilerContext,
	stmt *tree.Select,
	colNames tree.IdentifierList,
	viewDatabase string,
	viewName string,
	checkOption string,
	forAuthoring bool,
) (*plan.TableDef, error) {
	radixMagnitude := true
	if stored, ok := ctx.(*viewRegenerationContext); ok {
		radixMagnitude = stored.radixMagnitude
	}
	inferred, err := inferViewColumns(ctx, stmt, colNames, viewDatabase, viewName, forAuthoring)
	if err != nil {
		return nil, err
	}
	tableDef := plan.TableDef{Cols: inferred.columns}

	// Check alter and change the viewsql.
	rootSQL := ctx.GetRootSql()
	parserSQLMode := viewDefinitionSQLMode(ctx)
	viewSql := cleanHint(rootSQL, parserSQLMode)
	if len(viewSql) != 0 {
		if viewSql[0] == 'A' {
			viewSql = strings.Replace(viewSql, "ALTER", "CREATE", 1)
		}
		if viewSql[0] == 'a' {
			viewSql = strings.Replace(viewSql, "alter", "create", 1)
		}
	}
	persistedCreateSQL := rootSQL
	definitionStmt := cloneTreeSelect(stmt)
	target := &tree.CreateView{
		Name: tree.NewTableName(tree.Identifier(viewName), tree.ObjectNamePrefix{
			SchemaName: tree.Identifier(viewDatabase), ExplicitSchema: viewDatabase != "",
		}, nil),
		ColNames:    colNames,
		CheckOption: checkOption,
	}
	if stableViewSQL, stableSelect, rewritten := stableViewSQLWithExpandedStarsAndSelect(ctx, stmt, viewSql, inferred.expandedSelectLists, parserSQLMode, target); stableSelect != nil {
		// Keep the bound SELECT for metadata even if the SQL cannot be rewritten.
		definitionStmt = stableSelect
		if rewritten {
			viewSql = stableViewSQL
			persistedCreateSQL = stableViewSQL
		}
	} else if stableSelect, ok := viewSelectWithExpandedStars(stmt, inferred.expandedSelectLists); ok {
		// The capture contains resolved names for every bound query block, even
		// without stars. Nested projections need these names before qualified
		// identifiers or canonical literals are formatted for metadata replay.
		definitionStmt = stableSelect
	}
	if len(colNames) == 0 {
		definitionStmt = viewSelectWithStableOutputHeadings(definitionStmt, inferred.headings)
	}
	definitionStmt = tree.WithViewColumnNames(definitionStmt, colNames)

	lowerCaseTableNames := ctx.GetLowerCaseTableNames()
	var persistedRequiredProtocol *int64
	if inferred.requiredProtocol > 0 {
		persistedRequiredProtocol = &inferred.requiredProtocol
	}
	viewData, err := json.Marshal(ViewData{
		Stmt: viewSql,
		// Definition must be generated from the same star-expanded SELECT that is
		// persisted in Stmt. Formatting the original AST would let metadata replay
		// a later schema's columns even though the View itself remains frozen.
		Definition:              formatViewSQL(definitionStmt, parserSQLMode, tree.WithViewDefinition()),
		CheckOption:             strings.ToUpper(checkOption),
		DefaultDatabase:         ctx.DefaultDatabase(),
		SQLMode:                 &parserSQLMode,
		SecurityType:            getViewSecurityTypeFromContext(ctx),
		LowerCaseTableNames:     &lowerCaseTableNames,
		Dependencies:            inferred.dependencies,
		PowerNullOnNonFinite:    true,
		RadixMagnitude:          radixMagnitude,
		RequiredProtocolVersion: persistedRequiredProtocol,
		// Fresh authoring (CREATE/ALTER/CREATE-OR-REPLACE and restore) always
		// stamps the current CTE lexical generation; only definitions written
		// by releases before this marker lack the field.
		CTEScopeProtocol: &currentCTEScopeProtocolInstance,
	})
	if err != nil {
		return nil, err
	}
	tableDef.ViewSql = &plan.ViewDef{
		View: string(viewData),
	}
	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemViewRel,
		},
		{
			Key:   catalog.SystemRelAttr_CreateSQL,
			Value: persistedCreateSQL,
		},
	}
	tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		},
	})

	return &tableDef, nil
}

func viewDefinitionSQLMode(ctx CompilerContext) string {
	// Reformat replayed SQL with the same mode used to parse it.
	if replay, ok := ctx.(*viewRegenerationContext); ok {
		return replay.parserSQLMode
	}
	return *parserSQLModeFromContext(ctx)
}

func stableViewSQLWithExpandedStars(
	ctx CompilerContext,
	stmt *tree.Select,
	viewSql string,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (string, bool) {
	stableSQL, _, rewritten := stableViewSQLWithExpandedStarsAndSelect(ctx, stmt, viewSql, expandedSelectLists, viewDefinitionSQLMode(ctx), nil)
	return stableSQL, rewritten
}

func stableViewSQLWithExpandedStarsAndSelect(
	ctx CompilerContext,
	stmt *tree.Select,
	viewSql string,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
	parserSQLMode string,
	target *tree.CreateView,
) (string, *tree.Select, bool) {
	// SAMPLE(*) expands to a sampling operator during binding. The rewriter
	// leaves that query block intact while still stabilizing ordinary stars in
	// unrelated query blocks.
	if viewSql == "" || len(expandedSelectLists) == 0 || !viewSelectHasStar(stmt) {
		return viewSql, nil, false
	}

	stableSelect, ok := viewSelectWithExpandedStars(stmt, expandedSelectLists)
	if !ok {
		return viewSql, nil, false
	}

	stmts, err := mysql.ParseWithSQLMode(ctx.GetContext(), viewSql, ctx.GetLowerCaseTableNames(), parserSQLMode)
	if err != nil {
		return viewSql, stableSelect, false
	}
	defer func() {
		for _, statement := range stmts {
			statement.Free()
		}
	}()
	if len(stmts) == 0 {
		return viewSql, stableSelect, false
	}
	// Rebinding parses the first statement. Freeze its star before positional
	// aliases are applied, retaining subsequent statements byte for byte.
	var suffix string
	if len(stmts) > 1 {
		// The first statement may belong to another view. Persist just
		// the current definition using its own aliases and bound SELECT.
		for _, stmt := range stmts[1:] {
			switch stmt.(type) {
			case *tree.CreateView, *tree.AlterView:
				if target == nil {
					return viewSql, stableSelect, false
				}
				stable := *target
				stable.AsSource = stableSelect
				return formatStableViewSQL(&stable, parserSQLMode), stableSelect, true
			}
		}
		fragments, err := mysql.SplitSqlByStatementFragmentsWithSQLMode(ctx.GetContext(), viewSql, ctx.GetLowerCaseTableNames(), parserSQLMode)
		if err != nil || len(fragments) == 0 || fragments[0].SQL != viewSql[fragments[0].Start:fragments[0].End] {
			return viewSql, stableSelect, false
		}
		suffix = viewSql[fragments[0].End:]
	}

	switch viewStmt := stmts[0].(type) {
	case *tree.CreateView:
		stableStmt := *viewStmt
		stableStmt.AsSource = stableSelect
		return formatStableViewSQL(&stableStmt, parserSQLMode) + suffix, stableSelect, true
	case *tree.AlterView:
		stableStmt := &tree.CreateView{
			Name:     viewStmt.Name,
			ColNames: viewStmt.ColNames,
			AsSource: stableSelect,
		}
		return formatStableViewSQL(stableStmt, parserSQLMode) + suffix, stableSelect, true
	default:
		return viewSql, nil, false
	}
}

func formatStableViewSQL(stmt *tree.CreateView, parserSQLMode string) string {
	return formatViewSQL(stmt, parserSQLMode,
		tree.WithQuoteIdentifier(),
		tree.WithSingleQuoteString(),
		tree.WithModeIndependentHexTextLiterals(),
	)
}

func formatViewSQL(stmt tree.NodeFormatter, parserSQLMode string, opts ...tree.FmtCtxOption) string {
	// Stored SQL is parsed in the view's creation mode. The exported SELECT
	// can additionally use mode-independent spelling for text literals.
	if mysql.HasSQLMode(parserSQLMode, "NO_BACKSLASH_ESCAPES") {
		opts = append(opts, tree.WithNoBackslashEscape())
	}
	return tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
}

func viewSelectHasStar(stmt *tree.Select) bool {
	if stmt == nil {
		return false
	}
	return selectWithHasStar(stmt.With) ||
		selectStatementHasStar(stmt.Select) ||
		orderByHasStar(stmt.OrderBy) ||
		limitHasStar(stmt.Limit) ||
		timeWindowHasStar(stmt.TimeWindow)
}

func selectStatementHasStar(stmt tree.SelectStatement) bool {
	switch selectStmt := stmt.(type) {
	case *tree.SelectClause:
		return selectClauseHasStar(selectStmt)
	case *tree.Select:
		return viewSelectHasStar(selectStmt)
	case *tree.ParenSelect:
		return selectStatementHasStar(selectStmt.Select)
	case *tree.UnionClause:
		return selectStatementHasStar(selectStmt.Left) || selectStatementHasStar(selectStmt.Right)
	}
	return false
}

func selectWithHasStar(with *tree.With) bool {
	if with == nil {
		return false
	}
	for _, cte := range with.CTEs {
		if cte == nil {
			continue
		}
		selectStmt, ok := cte.Stmt.(tree.SelectStatement)
		if ok && selectStatementHasStar(selectStmt) {
			return true
		}
	}
	return false
}

func selectClauseHasStar(selectClause *tree.SelectClause) bool {
	if selectClause == nil {
		return false
	}
	for _, expr := range selectClause.Exprs {
		if selectExprHasStar(expr) {
			return true
		}
	}
	if fromHasStar(selectClause.From) {
		return true
	}
	if whereHasStar(selectClause.Where) || whereHasStar(selectClause.Having) {
		return true
	}
	return groupByHasStar(selectClause.GroupBy) || windowDefinitionsHaveStar(selectClause.Windows)
}

func windowDefinitionsHaveStar(definitions tree.WindowDefinitions) bool {
	for _, definition := range definitions {
		if definition == nil || definition.Spec == nil {
			continue
		}
		if exprsHasStar(definition.Spec.PartitionBy) || orderByHasStar(definition.Spec.OrderBy) {
			return true
		}
		if definition.Spec.Frame != nil {
			for _, bound := range []*tree.FrameBound{definition.Spec.Frame.Start, definition.Spec.Frame.End} {
				if bound != nil && exprHasStar(bound.Expr) {
					return true
				}
			}
		}
	}
	return false
}

func fromHasStar(from *tree.From) bool {
	if from == nil {
		return false
	}
	for _, table := range from.Tables {
		if tableExprHasStar(table) {
			return true
		}
	}
	return false
}

func tableExprHasStar(table tree.TableExpr) bool {
	switch tableExpr := table.(type) {
	case *tree.Select:
		return viewSelectHasStar(tableExpr)
	case *tree.Subquery:
		return selectStatementHasStar(tableExpr.Select)
	case *tree.AliasedTableExpr:
		return tableExprHasStar(tableExpr.Expr)
	case *tree.ParenTableExpr:
		return tableExprHasStar(tableExpr.Expr)
	case *tree.UnpivotTableExpr:
		return tableExprHasStar(tableExpr.Source)
	case *tree.JoinTableExpr:
		return tableExprHasStar(tableExpr.Left) || tableExprHasStar(tableExpr.Right) || joinCondHasStar(tableExpr.Cond)
	case *tree.ApplyTableExpr:
		return tableExprHasStar(tableExpr.Left) || tableExprHasStar(tableExpr.Right)
	case *tree.StatementSource:
		if selectStmt, ok := tableExpr.Statement.(*tree.Select); ok {
			return viewSelectHasStar(selectStmt)
		}
	case *tree.TableFunction:
		return exprHasStar(tableExpr.Func)
	}
	return false
}

func joinCondHasStar(cond tree.JoinCond) bool {
	onCond, ok := cond.(*tree.OnJoinCond)
	return ok && exprHasStar(onCond.Expr)
}

func whereHasStar(where *tree.Where) bool {
	return where != nil && exprHasStar(where.Expr)
}

func groupByHasStar(groupBy *tree.GroupByClause) bool {
	if groupBy == nil {
		return false
	}
	for _, exprs := range groupBy.GroupByExprsList {
		if exprsHasStar(exprs) {
			return true
		}
	}
	return exprsHasStar(groupBy.GroupingSet)
}

func exprsHasStar(exprs tree.Exprs) bool {
	for _, expr := range exprs {
		if exprHasStar(expr) {
			return true
		}
	}
	return false
}

func orderByHasStar(orderBy tree.OrderBy) bool {
	for _, order := range orderBy {
		if order != nil && exprHasStar(order.Expr) {
			return true
		}
	}
	return false
}

func limitHasStar(limit *tree.Limit) bool {
	return limit != nil && (exprHasStar(limit.Offset) || exprHasStar(limit.Count))
}

func timeWindowHasStar(timeWindow *tree.TimeWindow) bool {
	if timeWindow == nil {
		return false
	}
	if timeWindow.Interval != nil && exprHasStar(timeWindow.Interval.Val) {
		return true
	}
	if timeWindow.Sliding != nil && exprHasStar(timeWindow.Sliding.Val) {
		return true
	}
	return timeWindow.Fill != nil && exprHasStar(timeWindow.Fill.Val)
}

func exprHasStar(expr tree.Expr) bool {
	return exprValueHasStar(reflect.ValueOf(expr), make(map[treeClonePointer]struct{}))
}

func exprValueHasStar(value reflect.Value, visited map[treeClonePointer]struct{}) bool {
	if !value.IsValid() {
		return false
	}
	for value.Kind() == reflect.Interface {
		if value.IsNil() {
			return false
		}
		value = value.Elem()
	}
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return false
		}
		key := treeClonePointer{typ: value.Type(), ptr: value.Pointer()}
		if _, ok := visited[key]; ok {
			return false
		}
		visited[key] = struct{}{}
		if expr, ok := value.Interface().(tree.Expr); ok && directExprHasStar(expr) {
			return true
		}
		if sample, ok := value.Interface().(*tree.SampleExpr); ok {
			columns, isStar := sample.GetColumns()
			if isStar {
				return true
			}
			for _, column := range columns {
				if exprValueHasStar(reflect.ValueOf(column), visited) {
					return true
				}
			}
		}
		if subquery, ok := value.Interface().(*tree.Subquery); ok {
			return selectStatementHasStar(subquery.Select)
		}
		value = value.Elem()
	}
	if value.Kind() == reflect.Struct {
		if value.CanInterface() {
			if expr, ok := value.Interface().(tree.Expr); ok && directExprHasStar(expr) {
				return true
			}
		}
		for i := 0; i < value.NumField(); i++ {
			field := value.Field(i)
			if !field.CanInterface() {
				continue
			}
			if selectStmt, ok := field.Interface().(tree.SelectStatement); ok && selectStatementHasStar(selectStmt) {
				return true
			}
			if exprValueHasStar(field, visited) {
				return true
			}
		}
	}
	if value.Kind() == reflect.Slice || value.Kind() == reflect.Array {
		for i := 0; i < value.Len(); i++ {
			if exprValueHasStar(value.Index(i), visited) {
				return true
			}
		}
	}
	return false
}

func selectExprHasStar(selectExpr tree.SelectExpr) bool {
	return exprHasStar(selectExpr.Expr)
}

func selectClauseOutputHasStar(selectClause *tree.SelectClause) bool {
	if selectClause == nil {
		return false
	}
	for _, expr := range selectClause.Exprs {
		if directExprHasStar(expr.Expr) {
			return true
		}
	}
	return false
}

func selectClauseHasOrdinaryStar(selectClause *tree.SelectClause) bool {
	if selectClause == nil {
		return false
	}
	for _, expr := range selectClause.Exprs {
		switch expr := expr.Expr.(type) {
		case tree.UnqualifiedStar:
			return true
		case *tree.UnresolvedName:
			if expr.Star {
				return true
			}
		}
	}
	return false
}

func selectClauseHasSampleExpr(selectClause *tree.SelectClause) bool {
	if selectClause == nil {
		return false
	}
	for _, expr := range selectClause.Exprs {
		if _, ok := expr.Expr.(*tree.SampleExpr); ok {
			return true
		}
	}
	return false
}

func selectExprsHaveSampleExpr(exprs tree.SelectExprs) bool {
	for _, expr := range exprs {
		if _, ok := expr.Expr.(*tree.SampleExpr); ok {
			return true
		}
	}
	return false
}

func directExprHasStar(expr tree.Expr) bool {
	switch expr := expr.(type) {
	case tree.UnqualifiedStar:
		return true
	case *tree.UnresolvedName:
		return expr.Star
	case *tree.SampleExpr:
		_, isStar := expr.GetColumns()
		if isStar {
			return true
		}
	}
	return false
}

func viewSelectWithExpandedStars(
	stmt *tree.Select,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (*tree.Select, bool) {
	if stmt == nil {
		return nil, false
	}
	stableSelect := *stmt
	stableWith, withRewritten := viewWithWithExpandedStars(stmt.With, expandedSelectLists)
	stableSelect.With = stableWith
	stableStatement, statementRewritten := viewSelectStatementWithExpandedStars(stmt.Select, expandedSelectLists)
	stableSelect.Select = stableStatement
	stableOrderBy, orderByRewritten := viewOrderByWithExpandedStars(stmt.OrderBy, expandedSelectLists)
	stableSelect.OrderBy = stableOrderBy
	stableLimit, limitRewritten := viewLimitWithExpandedStars(stmt.Limit, expandedSelectLists)
	stableSelect.Limit = stableLimit
	stableTimeWindow, timeWindowRewritten := viewTimeWindowWithExpandedStars(stmt.TimeWindow, expandedSelectLists)
	stableSelect.TimeWindow = stableTimeWindow
	rewritten := withRewritten || statementRewritten || orderByRewritten || limitRewritten || timeWindowRewritten
	if stableStatement == nil || !rewritten {
		return nil, false
	}
	return &stableSelect, rewritten
}

func viewSelectStatementWithExpandedStars(
	stmt tree.SelectStatement,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.SelectStatement, bool) {
	switch selectStmt := stmt.(type) {
	case *tree.SelectClause:
		stableClause := *selectStmt
		rewritten := false
		if selectStmt.From != nil {
			stableFrom, fromRewritten := viewFromWithExpandedStars(selectStmt.From, expandedSelectLists)
			stableClause.From = stableFrom
			rewritten = fromRewritten
		}
		expandedSelectList, ok := expandedSelectLists[selectStmt]
		if ok {
			if selectClauseOutputHasStar(selectStmt) || len(expandedSelectList) != len(selectStmt.Exprs) {
				// A SAMPLE-only clause must be replaced by the captured SAMPLE
				// expression, not by a bare projection list supplied by an
				// incomplete/foreign capture map. The production capture always
				// preserves SAMPLE, while this guard keeps malformed input from
				// silently changing the query shape.
				if selectClauseHasSampleExpr(selectStmt) &&
					!selectClauseHasOrdinaryStar(selectStmt) &&
					!selectExprsHaveSampleExpr(expandedSelectList) {
					stableExprs, exprsRewritten := viewSelectExprsWithExpandedStars(selectStmt.Exprs, expandedSelectLists)
					stableClause.Exprs = stableExprs
					rewritten = rewritten || exprsRewritten
				} else {
					stableExprs, exprsRewritten := viewSelectExprsWithExpandedStars(expandedSelectList, expandedSelectLists)
					stableClause.Exprs = stableExprs
					rewritten = true
					rewritten = rewritten || exprsRewritten
				}
			} else {
				stableExprs, exprsRewritten := viewSelectExprsWithExpandedStableHeadings(selectStmt.Exprs, expandedSelectList, expandedSelectLists)
				stableClause.Exprs = stableExprs
				rewritten = true
				rewritten = rewritten || exprsRewritten
			}
		} else {
			stableExprs, exprsRewritten := viewSelectExprsWithExpandedStars(selectStmt.Exprs, expandedSelectLists)
			stableClause.Exprs = stableExprs
			rewritten = rewritten || exprsRewritten
		}
		if stableWhere, whereRewritten := viewWhereWithExpandedStars(selectStmt.Where, expandedSelectLists); whereRewritten {
			stableClause.Where = stableWhere
			rewritten = true
		}
		if stableHaving, havingRewritten := viewWhereWithExpandedStars(selectStmt.Having, expandedSelectLists); havingRewritten {
			stableClause.Having = stableHaving
			rewritten = true
		}
		if stableGroupBy, groupByRewritten := viewGroupByWithExpandedStars(selectStmt.GroupBy, expandedSelectLists); groupByRewritten {
			stableClause.GroupBy = stableGroupBy
			rewritten = true
		}
		if stableWindows, windowsRewritten := viewWindowDefinitionsWithExpandedStars(selectStmt.Windows, expandedSelectLists); windowsRewritten {
			stableClause.Windows = stableWindows
			rewritten = true
		}
		return &stableClause, rewritten
	case *tree.Select:
		stableSelect := *selectStmt
		stableWith, withRewritten := viewWithWithExpandedStars(selectStmt.With, expandedSelectLists)
		stableSelect.With = stableWith
		stableStatement, statementRewritten := viewSelectStatementWithExpandedStars(selectStmt.Select, expandedSelectLists)
		stableSelect.Select = stableStatement
		stableOrderBy, orderByRewritten := viewOrderByWithExpandedStars(selectStmt.OrderBy, expandedSelectLists)
		stableSelect.OrderBy = stableOrderBy
		stableLimit, limitRewritten := viewLimitWithExpandedStars(selectStmt.Limit, expandedSelectLists)
		stableSelect.Limit = stableLimit
		stableTimeWindow, timeWindowRewritten := viewTimeWindowWithExpandedStars(selectStmt.TimeWindow, expandedSelectLists)
		stableSelect.TimeWindow = stableTimeWindow
		return &stableSelect, withRewritten || statementRewritten || orderByRewritten || limitRewritten || timeWindowRewritten
	case *tree.ParenSelect:
		stableParen := *selectStmt
		stableStatement, rewritten := viewSelectStatementWithExpandedStars(selectStmt.Select, expandedSelectLists)
		if stableStatement == nil {
			return nil, false
		}
		stableSelect, ok := stableStatement.(*tree.Select)
		if !ok {
			return nil, false
		}
		stableParen.Select = stableSelect
		return &stableParen, rewritten
	case *tree.UnionClause:
		stableUnion := *selectStmt
		left, leftRewritten := viewSelectStatementWithExpandedStars(selectStmt.Left, expandedSelectLists)
		right, rightRewritten := viewSelectStatementWithExpandedStars(selectStmt.Right, expandedSelectLists)
		if left == nil || right == nil {
			return nil, false
		}
		stableUnion.Left = left
		stableUnion.Right = right
		return &stableUnion, leftRewritten || rightRewritten
	default:
		return stmt, false
	}
}

func viewWithWithExpandedStars(
	with *tree.With,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (*tree.With, bool) {
	if with == nil {
		return nil, false
	}
	stableWith := *with
	stableWith.CTEs = make([]*tree.CTE, len(with.CTEs))
	rewritten := false
	for i, cte := range with.CTEs {
		if cte == nil {
			continue
		}
		stableCTE := *cte
		selectStmt, ok := cte.Stmt.(tree.SelectStatement)
		if !ok {
			stableWith.CTEs[i] = &stableCTE
			continue
		}
		stableStmt, cteRewritten := viewSelectStatementWithExpandedStars(selectStmt, expandedSelectLists)
		if stableStmt != nil {
			stableCTE.Stmt = stableStmt
		}
		stableWith.CTEs[i] = &stableCTE
		rewritten = rewritten || cteRewritten
	}
	return &stableWith, rewritten
}

func viewSelectExprsWithExpandedStars(
	exprs tree.SelectExprs,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.SelectExprs, bool) {
	if len(exprs) == 0 {
		return exprs, false
	}
	stableExprs := make(tree.SelectExprs, len(exprs))
	rewritten := false
	for i, expr := range exprs {
		stableExprs[i] = expr
		stableExpr, exprRewritten := viewExprWithExpandedStars(expr.Expr, expandedSelectLists)
		if exprRewritten {
			stableExprs[i].Expr = stableExpr
			rewritten = true
		} else {
			stableExprs[i].Expr = cloneTreeExpr(expr.Expr)
		}
		if expr.As != nil {
			stableExprs[i].As = tree.NewCStr(expr.As.Origin(), 1)
		}
	}
	return stableExprs, rewritten
}

// viewSelectWithStableOutputHeadings keeps the public names assigned during
// CREATE VIEW stable after binding has qualified identifiers. A bare column
// already derives the same heading from its final identifier, while a
// compound expression such as `a + 1` would otherwise replay as `t.a + 1`.
// Aliases are added only when the expression's actual mode-independent
// persisted rendering differs from the resolved heading, preserving the
// existing SQL shape for stable column and literal projections.
func viewSelectWithStableOutputHeadings(stmt *tree.Select, headings []string) *tree.Select {
	if stmt == nil || len(headings) == 0 {
		return stmt
	}
	clause := viewTopLevelSelectClause(stmt.Select)
	if clause == nil || len(clause.Exprs) != len(headings) {
		return stmt
	}
	clause.Exprs = viewSelectExprsWithStableOutputHeadings(clause.Exprs, headings)
	return stmt
}

func viewTopLevelSelectClause(stmt tree.SelectStatement) *tree.SelectClause {
	switch selectStmt := stmt.(type) {
	case *tree.SelectClause:
		return selectStmt
	case *tree.Select:
		return viewTopLevelSelectClause(selectStmt.Select)
	case *tree.ParenSelect:
		if selectStmt.Select == nil {
			return nil
		}
		return viewTopLevelSelectClause(selectStmt.Select)
	case *tree.UnionClause:
		return viewTopLevelSelectClause(selectStmt.Left)
	default:
		return nil
	}
}

func viewSelectExprsWithStableOutputHeadings(
	exprs tree.SelectExprs,
	headings []string,
) tree.SelectExprs {
	stableExprs := cloneTreeSelectExprs(exprs)
	for i := range stableExprs {
		if stableExprs[i].As != nil && !stableExprs[i].As.Empty() {
			continue
		}
		if i >= len(headings) || !viewExprNeedsHeadingAlias(stableExprs[i].Expr, headings[i]) {
			continue
		}
		stableExprs[i].As = tree.NewCStr(headings[i], 1)
	}
	return stableExprs
}

func viewExprNeedsHeadingAlias(expr tree.Expr, heading string) bool {
	if heading == "" {
		return false
	}
	if _, ok := unwrapParenExpr(expr).(*tree.UnresolvedName); ok {
		return false
	}
	return tree.StringWithOpts(expr, dialect.MYSQL,
		tree.WithSingleQuoteString(), tree.WithQuoteIdentifier(),
		tree.WithModeIndependentStringLiterals()) != heading
}

func viewSelectExprsWithExpandedStableHeadings(
	originalExprs tree.SelectExprs,
	expandedExprs tree.SelectExprs,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.SelectExprs, bool) {
	stableExprs := make(tree.SelectExprs, len(expandedExprs))
	rewritten := false
	for i, expandedExpr := range expandedExprs {
		stableExprs[i] = expandedExpr
		stableExprs[i].Expr = cloneTreeExpr(expandedExpr.Expr)
		if expandedExpr.As != nil {
			stableExprs[i].As = tree.NewCStr(expandedExpr.As.Origin(), 1)
		}
		if i >= len(originalExprs) {
			continue
		}
		// A resolved simple expression can carry a synthetic heading alias from
		// binding. Keep the original SQL shape when that alias is not needed;
		// retain aliases only when they stabilize a changed expression heading.
		if (originalExprs[i].As == nil || originalExprs[i].As.Empty()) &&
			stableExprs[i].As != nil && !viewExprNeedsHeadingAlias(stableExprs[i].Expr, stableExprs[i].As.Origin()) {
			stableExprs[i].As = nil
		}
		if rewriteClonedExprSubqueriesWithExpandedStars(
			reflect.ValueOf(originalExprs[i].Expr),
			reflect.ValueOf(stableExprs[i].Expr),
			expandedSelectLists,
			make(map[treeClonePointer]struct{}),
		) {
			rewritten = true
		}
	}
	return stableExprs, rewritten
}

func viewWhereWithExpandedStars(
	where *tree.Where,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (*tree.Where, bool) {
	if where == nil {
		return nil, false
	}
	stableWhere := *where
	stableExpr, rewritten := viewExprWithExpandedStars(where.Expr, expandedSelectLists)
	stableWhere.Expr = stableExpr
	return &stableWhere, rewritten
}

func viewGroupByWithExpandedStars(
	groupBy *tree.GroupByClause,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (*tree.GroupByClause, bool) {
	if groupBy == nil {
		return nil, false
	}
	stableGroupBy := *groupBy
	rewritten := false
	if len(groupBy.GroupByExprsList) > 0 {
		stableGroupBy.GroupByExprsList = make([]tree.Exprs, len(groupBy.GroupByExprsList))
		for i, exprs := range groupBy.GroupByExprsList {
			stableExprs, exprsRewritten := viewExprsWithExpandedStars(exprs, expandedSelectLists)
			stableGroupBy.GroupByExprsList[i] = stableExprs
			rewritten = rewritten || exprsRewritten
		}
	}
	if stableGroupingSet, groupingSetRewritten := viewExprsWithExpandedStars(groupBy.GroupingSet, expandedSelectLists); groupingSetRewritten {
		stableGroupBy.GroupingSet = stableGroupingSet
		rewritten = true
	}
	return &stableGroupBy, rewritten
}

func viewWindowDefinitionsWithExpandedStars(
	definitions tree.WindowDefinitions,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.WindowDefinitions, bool) {
	if len(definitions) == 0 {
		return definitions, false
	}
	stableDefinitions := make(tree.WindowDefinitions, len(definitions))
	rewritten := false
	for i, definition := range definitions {
		if definition == nil {
			continue
		}
		stableDefinition := *definition
		if definition.Name != nil {
			stableDefinition.Name = tree.NewCStr(definition.Name.Origin(), 1)
		}
		if definition.Spec != nil {
			stableSpec := *definition.Spec
			var fieldRewritten bool
			stableSpec.PartitionBy, fieldRewritten = viewExprsWithExpandedStars(definition.Spec.PartitionBy, expandedSelectLists)
			rewritten = rewritten || fieldRewritten
			stableSpec.OrderBy, fieldRewritten = viewOrderByWithExpandedStars(definition.Spec.OrderBy, expandedSelectLists)
			rewritten = rewritten || fieldRewritten
			if definition.Spec.Frame != nil {
				stableFrame := *definition.Spec.Frame
				if definition.Spec.Frame.Start != nil {
					stableStart := *definition.Spec.Frame.Start
					stableStart.Expr, fieldRewritten = viewExprWithExpandedStars(definition.Spec.Frame.Start.Expr, expandedSelectLists)
					rewritten = rewritten || fieldRewritten
					stableFrame.Start = &stableStart
				}
				if definition.Spec.Frame.End != nil {
					stableEnd := *definition.Spec.Frame.End
					stableEnd.Expr, fieldRewritten = viewExprWithExpandedStars(definition.Spec.Frame.End.Expr, expandedSelectLists)
					rewritten = rewritten || fieldRewritten
					stableFrame.End = &stableEnd
				}
				stableSpec.Frame = &stableFrame
			}
			stableDefinition.Spec = &stableSpec
		}
		stableDefinitions[i] = &stableDefinition
	}
	return stableDefinitions, rewritten
}

func viewExprsWithExpandedStars(
	exprs tree.Exprs,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.Exprs, bool) {
	if len(exprs) == 0 {
		return exprs, false
	}
	stableExprs := make(tree.Exprs, len(exprs))
	rewritten := false
	for i, expr := range exprs {
		stableExpr, exprRewritten := viewExprWithExpandedStars(expr, expandedSelectLists)
		stableExprs[i] = stableExpr
		rewritten = rewritten || exprRewritten
	}
	return stableExprs, rewritten
}

func viewOrderByWithExpandedStars(
	orderBy tree.OrderBy,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.OrderBy, bool) {
	if len(orderBy) == 0 {
		return orderBy, false
	}
	stableOrderBy := make(tree.OrderBy, len(orderBy))
	rewritten := false
	for i, order := range orderBy {
		if order == nil {
			continue
		}
		stableOrder := *order
		stableExpr, exprRewritten := viewExprWithExpandedStars(order.Expr, expandedSelectLists)
		stableOrder.Expr = stableExpr
		stableOrderBy[i] = &stableOrder
		rewritten = rewritten || exprRewritten
	}
	return stableOrderBy, rewritten
}

func viewLimitWithExpandedStars(
	limit *tree.Limit,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (*tree.Limit, bool) {
	if limit == nil {
		return nil, false
	}
	stableLimit := *limit
	offset, offsetRewritten := viewExprWithExpandedStars(limit.Offset, expandedSelectLists)
	count, countRewritten := viewExprWithExpandedStars(limit.Count, expandedSelectLists)
	stableLimit.Offset = offset
	stableLimit.Count = count
	return &stableLimit, offsetRewritten || countRewritten
}

func viewTimeWindowWithExpandedStars(
	timeWindow *tree.TimeWindow,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (*tree.TimeWindow, bool) {
	if timeWindow == nil {
		return nil, false
	}
	stableTimeWindow := *timeWindow
	rewritten := false
	if timeWindow.Interval != nil {
		stableInterval := *timeWindow.Interval
		stableVal, valRewritten := viewExprWithExpandedStars(timeWindow.Interval.Val, expandedSelectLists)
		stableInterval.Val = stableVal
		stableTimeWindow.Interval = &stableInterval
		rewritten = rewritten || valRewritten
	}
	if timeWindow.Sliding != nil {
		stableSliding := *timeWindow.Sliding
		stableVal, valRewritten := viewExprWithExpandedStars(timeWindow.Sliding.Val, expandedSelectLists)
		stableSliding.Val = stableVal
		stableTimeWindow.Sliding = &stableSliding
		rewritten = rewritten || valRewritten
	}
	if timeWindow.Fill != nil {
		stableFill := *timeWindow.Fill
		stableVal, valRewritten := viewExprWithExpandedStars(timeWindow.Fill.Val, expandedSelectLists)
		stableFill.Val = stableVal
		stableTimeWindow.Fill = &stableFill
		rewritten = rewritten || valRewritten
	}
	return &stableTimeWindow, rewritten
}

func viewExprWithExpandedStars(
	expr tree.Expr,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.Expr, bool) {
	if expr == nil {
		return nil, false
	}
	stableExpr := cloneTreeExpr(expr)
	rewritten := rewriteClonedExprSubqueriesWithExpandedStars(
		reflect.ValueOf(expr),
		reflect.ValueOf(stableExpr),
		expandedSelectLists,
		make(map[treeClonePointer]struct{}),
	)
	return stableExpr, rewritten
}

func rewriteClonedExprSubqueriesWithExpandedStars(
	original reflect.Value,
	cloned reflect.Value,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
	visited map[treeClonePointer]struct{},
) bool {
	if !original.IsValid() || !cloned.IsValid() {
		return false
	}
	for original.Kind() == reflect.Interface {
		if original.IsNil() {
			return false
		}
		original = original.Elem()
	}
	for cloned.Kind() == reflect.Interface {
		if cloned.IsNil() {
			return false
		}
		cloned = cloned.Elem()
	}
	if original.Kind() == reflect.Pointer {
		if original.IsNil() {
			return false
		}
		key := treeClonePointer{typ: original.Type(), ptr: original.Pointer()}
		if _, ok := visited[key]; ok {
			return false
		}
		visited[key] = struct{}{}
		if sample, ok := original.Interface().(*tree.SampleExpr); ok {
			clonedSample, ok := cloned.Interface().(*tree.SampleExpr)
			if !ok {
				return false
			}
			originalColumns, isStar := sample.GetColumns()
			clonedColumns, _ := clonedSample.GetColumns()
			if len(clonedColumns) != len(originalColumns) {
				clonedColumns = make(tree.Exprs, len(originalColumns))
			} else {
				clonedColumns = append(tree.Exprs(nil), clonedColumns...)
			}
			rewritten := false
			for i, column := range originalColumns {
				stableColumn, columnRewritten := viewExprWithExpandedStars(column, expandedSelectLists)
				clonedColumns[i] = stableColumn
				rewritten = rewritten || columnRewritten
			}
			if rewritten {
				clonedSample.SetColumns(clonedColumns, isStar)
			}
			return rewritten
		}
		if subquery, ok := original.Interface().(*tree.Subquery); ok {
			stableStatement, rewritten := viewSelectStatementWithExpandedStars(subquery.Select, expandedSelectLists)
			if rewritten && stableStatement != nil && cloned.Kind() == reflect.Pointer && !cloned.IsNil() {
				if clonedSubquery, ok := cloned.Interface().(*tree.Subquery); ok {
					clonedSubquery.Select = stableStatement
				}
			}
			return rewritten
		}
		original = original.Elem()
		if cloned.Kind() == reflect.Pointer {
			if cloned.IsNil() {
				return false
			}
			cloned = cloned.Elem()
		}
	}
	rewritten := false
	switch original.Kind() {
	case reflect.Struct:
		if cloned.Kind() != reflect.Struct {
			return false
		}
		for i := 0; i < original.NumField() && i < cloned.NumField(); i++ {
			originalField := original.Field(i)
			clonedField := cloned.Field(i)
			if !originalField.CanInterface() {
				continue
			}
			if selectStmt, ok := originalField.Interface().(tree.SelectStatement); ok {
				stableStatement, fieldRewritten := viewSelectStatementWithExpandedStars(selectStmt, expandedSelectLists)
				if fieldRewritten && stableStatement != nil && clonedField.CanSet() {
					stableValue := reflect.ValueOf(stableStatement)
					if stableValue.Type().AssignableTo(clonedField.Type()) {
						clonedField.Set(stableValue)
					}
				}
				rewritten = rewritten || fieldRewritten
				continue
			}
			rewritten = rewriteClonedExprSubqueriesWithExpandedStars(originalField, clonedField, expandedSelectLists, visited) || rewritten
		}
	case reflect.Slice, reflect.Array:
		if cloned.Kind() != reflect.Slice && cloned.Kind() != reflect.Array {
			return false
		}
		for i := 0; i < original.Len() && i < cloned.Len(); i++ {
			rewritten = rewriteClonedExprSubqueriesWithExpandedStars(original.Index(i), cloned.Index(i), expandedSelectLists, visited) || rewritten
		}
	}
	return rewritten
}

func viewFromWithExpandedStars(
	from *tree.From,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (*tree.From, bool) {
	if from == nil {
		return nil, false
	}
	stableFrom := *from
	tables, rewritten := viewTableExprsWithExpandedStars(from.Tables, expandedSelectLists)
	stableFrom.Tables = tables
	return &stableFrom, rewritten
}

func viewTableExprsWithExpandedStars(
	tables tree.TableExprs,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.TableExprs, bool) {
	if len(tables) == 0 {
		return tables, false
	}
	stableTables := make(tree.TableExprs, len(tables))
	rewritten := false
	for i, table := range tables {
		stableTable, tableRewritten := viewTableExprWithExpandedStars(table, expandedSelectLists)
		stableTables[i] = stableTable
		rewritten = rewritten || tableRewritten
	}
	return stableTables, rewritten
}

func viewTableExprWithExpandedStars(
	table tree.TableExpr,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.TableExpr, bool) {
	switch tableExpr := table.(type) {
	case *tree.Select:
		return viewSelectWithExpandedStars(tableExpr, expandedSelectLists)
	case *tree.Subquery:
		stableSubquery := *tableExpr
		stableStatement, rewritten := viewSelectStatementWithExpandedStars(tableExpr.Select, expandedSelectLists)
		stableSubquery.Select = stableStatement
		return &stableSubquery, rewritten
	case *tree.AliasedTableExpr:
		stableAliased := *tableExpr
		stableExpr, rewritten := viewTableExprWithExpandedStars(tableExpr.Expr, expandedSelectLists)
		stableAliased.Expr = stableExpr
		return &stableAliased, rewritten
	case *tree.ParenTableExpr:
		stableParen := *tableExpr
		stableExpr, rewritten := viewTableExprWithExpandedStars(tableExpr.Expr, expandedSelectLists)
		stableParen.Expr = stableExpr
		return &stableParen, rewritten
	case *tree.UnpivotTableExpr:
		stableUnpivot := *tableExpr
		stableExpr, rewritten := viewTableExprWithExpandedStars(tableExpr.Source, expandedSelectLists)
		stableUnpivot.Source = stableExpr
		return &stableUnpivot, rewritten
	case *tree.JoinTableExpr:
		stableJoin := *tableExpr
		left, leftRewritten := viewTableExprWithExpandedStars(tableExpr.Left, expandedSelectLists)
		right, rightRewritten := viewTableExprWithExpandedStars(tableExpr.Right, expandedSelectLists)
		cond, condRewritten := viewJoinCondWithExpandedStars(tableExpr.Cond, expandedSelectLists)
		stableJoin.Left = left
		stableJoin.Right = right
		stableJoin.Cond = cond
		return &stableJoin, leftRewritten || rightRewritten || condRewritten
	case *tree.ApplyTableExpr:
		stableApply := *tableExpr
		left, leftRewritten := viewTableExprWithExpandedStars(tableExpr.Left, expandedSelectLists)
		right, rightRewritten := viewTableExprWithExpandedStars(tableExpr.Right, expandedSelectLists)
		stableApply.Left = left
		stableApply.Right = right
		return &stableApply, leftRewritten || rightRewritten
	case *tree.StatementSource:
		stableSource := *tableExpr
		if selectStmt, ok := tableExpr.Statement.(*tree.Select); ok {
			stableSelect, rewritten := viewSelectWithExpandedStars(selectStmt, expandedSelectLists)
			if rewritten {
				stableSource.Statement = stableSelect
				return &stableSource, true
			}
		}
		return &stableSource, false
	case *tree.TableFunction:
		stableFunction := *tableExpr
		stableFunc, rewritten := viewExprWithExpandedStars(tableExpr.Func, expandedSelectLists)
		if funcExpr, ok := stableFunc.(*tree.FuncExpr); ok {
			stableFunction.Func = funcExpr
		}
		return &stableFunction, rewritten
	default:
		return table, false
	}
}

func viewJoinCondWithExpandedStars(
	cond tree.JoinCond,
	expandedSelectLists map[*tree.SelectClause]tree.SelectExprs,
) (tree.JoinCond, bool) {
	onCond, ok := cond.(*tree.OnJoinCond)
	if !ok {
		return cond, false
	}
	stableCond := *onCond
	stableExpr, rewritten := viewExprWithExpandedStars(onCond.Expr, expandedSelectLists)
	stableCond.Expr = stableExpr
	return &stableCond, rewritten
}

// CTAS writes the temporal fractional precision into both plan fields used
// by schema metadata. Expression types may carry the precision only in Scale.
func ctasTemporalSchemaType(typ plan.Type) plan.Type {
	switch types.T(typ.Id) {
	case types.T_time, types.T_datetime, types.T_timestamp:
		if typ.Scale >= 0 && typ.Scale <= MaxFsp {
			typ.Width = typ.Scale
		}
	}
	return typ
}

// RefreshPreparedCTASInferredColumns aligns columns inferred from AS SELECT
// with the execute-time query. Explicit column definitions remain the user's
// schema contract even when a parameter changes the source domain.
func RefreshPreparedCTASInferredColumns(ctx context.Context, p, original *Plan, stmt tree.Statement) error {
	ctas, ok := stmt.(*tree.CreateTable)
	if !ok || !ctas.IsAsSelect || p == nil || original == nil || original.GetDdl() == nil ||
		original.GetDdl().Query == nil || p.GetDdl() == nil ||
		p.GetDdl().Query == nil || p.GetDdl().GetCreateTable() == nil ||
		p.GetDdl().GetCreateTable().TableDef == nil {
		return nil
	}
	explicit := make(map[string]struct{})
	for _, item := range ctas.Defs {
		if col, ok := item.(*tree.ColumnTableDef); ok && col.Name != nil {
			explicit[strings.ToLower(col.Name.ColName())] = struct{}{}
		}
	}
	query := &Plan{Plan: &plan.Plan_Query{Query: p.GetDdl().Query}}
	originalQuery := &Plan{Plan: &plan.Plan_Query{Query: original.GetDdl().Query}}
	originalColumns := GetResultColumnsFromPlan(originalQuery)
	runtimeColumns := GetResultColumnsFromPlan(query)
	if len(originalColumns) != len(runtimeColumns) {
		return moerr.NewInternalError(ctx, "prepared CTAS source column count changed")
	}
	// buildTableDefs places target-only explicit columns first and SELECT slots
	// next, in output order. Physical hidden/system columns follow that block.
	// Count the prefix from the original output rather than searching by name:
	// a later physical column could happen to have the same name.
	targetOnlyCount := 0
	for name := range explicit {
		found := false
		for _, source := range originalColumns {
			if source != nil && strings.EqualFold(name, source.Name) {
				found = true
				break
			}
		}
		if !found {
			targetOnlyCount++
		}
	}
	targetColumns := p.GetDdl().GetCreateTable().TableDef.Cols
	if len(targetColumns) < targetOnlyCount+len(originalColumns) {
		return moerr.NewInternalError(ctx, "prepared CTAS source columns are missing from target")
	}
	g := p.GetDdl().Query.IntegerPrecision
	var integerValues []function.IntegerLogicalPrecision
	if g != nil {
		integerValues = evaluateIntegerPrecision(g)
	}
	for i, source := range runtimeColumns {
		if source == nil || originalColumns[i] == nil ||
			!strings.EqualFold(source.Name, originalColumns[i].Name) {
			return moerr.NewInternalError(ctx, "prepared CTAS source column identity changed")
		}
		target := targetColumns[targetOnlyCount+i]
		if target.Hidden || !strings.EqualFold(target.Name, originalColumns[i].Name) {
			return moerr.NewInternalError(ctx, "prepared CTAS target column order changed")
		}
		if _, fixed := explicit[strings.ToLower(target.Name)]; fixed {
			continue
		}
		if reflect.DeepEqual(source.Typ, originalColumns[i].Typ) {
			continue
		}
		if source.Typ.NotNullable != originalColumns[i].Typ.NotNullable {
			return moerr.NewNotSupportedf(ctx,
				"prepared CTAS inferred column %q changed nullability", target.Name)
		}
		if target.Default != nil && (target.Default.Expr != nil || target.Default.OriginString != "") {
			return moerr.NewNotSupportedf(ctx,
				"prepared CTAS inferred column %q has a type-dependent default", target.Name)
		}
		target.Typ = ctasTemporalSchemaType(source.Typ)
		if g != nil && i < len(g.Outputs) {
			target.Typ = integerSchemaType(target.Typ, g, g.Outputs[i], false, integerValues)
		}
	}
	return nil
}

// DeepCopyCTASSource prepares a private source for inference, the follow-up
// INSERT and privilege planning. The returned pages identify only generated
// projections, so inference can preserve the original output slots and defaults.
func DeepCopyCTASSource(source *tree.Select) (*tree.Select, []*tree.Select) {
	stmt := DeepCopySelect(source)
	var pages []*tree.Select
	limits, outerPages := 0, 0
	for page := stmt; page != nil; {
		if page.Limit != nil {
			limits++
			outerPages = len(pages)
		}
		paren, ok := page.Select.(*tree.ParenSelect)
		if !ok || paren.Select == nil {
			break
		}
		if page.IsPerform || page.DeprecatedInto || page.RewriteOption != nil ||
			page.RankOption != nil || page.Ep != nil || len(page.IntoVars) > 0 ||
			page.TimeWindow != nil || page.SelectLockInfo != nil {
			return stmt, nil
		}
		if page.Limit != nil || len(page.OrderBy) > 0 {
			pages = append(pages, page)
		}
		page = paren.Select
	}
	// A single page shares its source scope, including unprojected sort
	// keys. With multiple limits, an ORDER BY above a completed page must
	// sort its output, never change which rows that page selected.
	if limits < 2 {
		return stmt, nil
	}
	pages = pages[:outerPages]
	for _, page := range pages {
		inner := page.Select.(*tree.ParenSelect).Select
		child := tree.NewAliasedTableExpr(tree.NewParenTableExpr(inner), "__mo_ctas_page", nil)
		page.Select = &tree.SelectClause{
			Exprs: tree.SelectExprs{{Expr: tree.UnqualifiedStar{}}},
			From:  tree.NewFrom(tree.TableExprs{child}),
		}
	}
	return stmt, pages
}

func genAsSelectCols(
	ctx CompilerContext,
	storageCtx context.Context,
	stmt *tree.Select,
	pages []*tree.Select,
	isPrepareStmt bool,
	explicitTargetColumns map[string]struct{},
) ([]*ColDef, *Query, int64, error) {
	var err error
	var rootId int32
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, isPrepareStmt, false)
	builder.zeroScalarPolicy = zeroScalarRetainOnly
	defer builder.registerSyntheticPages(pages)()
	bindCtx := NewBindContext(builder, nil)
	if IsSnapshotValid(ctx.GetSnapshot()) {
		bindCtx.snapshot = ctx.GetSnapshot()
	}
	var executionProtocol int64
	if !isPrepareStmt {
		bindCtx.ctasExecutionProtocolRequirement = &executionProtocol
	}

	if rootId, err = builder.bindSelect(stmt, bindCtx, true); err != nil {
		return nil, nil, 0, err
	}
	outputColumnProvenance := make([]OutputColumnProvenance, len(bindCtx.headings))
	for i := range outputColumnProvenance {
		outputColumnProvenance[i] = bindCtx.outputColumnProvenanceForProject(int32(i))
	}
	builder.qry.Steps = append(builder.qry.Steps, rootId)
	// CTAS metadata must reflect the final query output: outer joins and scalar
	// subqueries can synthesize NULLs even when their source columns are NOT NULL.
	query, err := builder.createQuery()
	if err != nil {
		return nil, nil, 0, err
	}
	if err = ValidateUnresolvedIndexHints(ctx.GetContext(), query); err != nil {
		return nil, nil, 0, err
	}
	rootNode := query.Nodes[query.Steps[query.MainOutputStep()]]

	cols := make([]*plan.ColDef, len(rootNode.ProjectList))
	var integerValues []function.IntegerLogicalPrecision
	if query.IntegerPrecision != nil {
		integerValues = evaluateIntegerPrecision(query.IntegerPrecision)
	}

	for i, expr := range rootNode.ProjectList {
		typ := expr.Typ
		provenance := outputColumnProvenance[i]
		if provenance.State == ProvenanceSingleSource && provenance.Source != nil {
			if isEnumOrSetPlanType(&provenance.Source.Metadata.Typ) {
				typ = provenance.Source.Metadata.Typ
				typ.NotNullable = expr.Typ.NotNullable
			}
		} else {
			// Numeric attribute masks carry only on the direct single-source
			// channel. Any other output (computed expression, set-operation
			// result, aggregate, literal) is a semantic boundary: a UNION's
			// packet-only retained UNSIGNED bit must not persist into the CTAS
			// target, which would reject negative assignments.
			typ.NumericAttributes = 0
		}
		typ = ctasTemporalSchemaType(decimalDivSchemaType(typ, provenance))
		if g := query.IntegerPrecision; g != nil && i < len(g.Outputs) {
			typ = integerSchemaType(typ, g, g.Outputs[i], false, integerValues)
		}
		typ = ctasColumnStorageType(storageCtx, typ)

		// CTAS creates a new table from the query result.  A source column's
		// AUTO_INCREMENT attribute is not part of that result schema and must
		// not be copied to the new table.
		inheritedAutoIncr := typ.AutoIncr
		if provenance.State == ProvenanceSingleSource && provenance.Source != nil {
			inheritedAutoIncr = inheritedAutoIncr || provenance.Source.Metadata.Typ.AutoIncr
		}
		typ.AutoIncr = false
		nullAbility := ctasExprCanBeNull(expr)
		if provenance.State == ProvenanceSingleSource && provenance.Source != nil {
			nullAbility = nullAbility || provenance.Source.Metadata.NullAbility
		}
		defaultDef := &plan.Default{NullAbility: nullAbility}
		if provenance.State == ProvenanceSingleSource && provenance.Source != nil {
			switch provenance.CTASDefaultPolicy {
			case CTASDefaultInheritSource, CTASDefaultInheritViewSource:
				if provenance.Source.Metadata.Default != nil {
					defaultDef = DeepCopyDefault(provenance.Source.Metadata.Default)
					defaultDef.NullAbility = nullAbility
					if defaultDef.Expr != nil && defaultDef.OriginString != "" &&
						provenance.Source.Metadata.Typ.Id != typ.Id &&
						(types.T(typ.Id).IsRune() || types.T(provenance.Source.Metadata.Typ.Id).IsRune()) {
						// the column is stored as another type than its source
						// (CHAR vs RuneX): the bound default packs the source's
						// type, so bind it again for this column
						defaultDef.Expr = nil
					}
					if defaultDef.Expr == nil && defaultDef.OriginString != "" {
						defaultDef, err = buildCTASDefaultFromOrigin(
							ctx, typ, nullAbility, defaultDef.OriginString, "inherited default")
						if err != nil {
							return nil, nil, 0, err
						}
					}
				}
			}
		}
		// A derived expression that is guaranteed to be non-NULL needs an
		// executable type default in the materialized CTAS schema. This covers
		// neutral-value aggregates such as COUNT and the BIT_* family without
		// copying defaults through semantic expression boundaries.
		if provenance.CTASDefaultPolicy == CTASDefaultUseTypeDefault {
			defaultDef, err = buildCTASDefaultForView(ctx, typ, nullAbility)
			if err != nil {
				return nil, nil, 0, err
			}
		}

		// AUTO_INCREMENT columns have no ordinary source default. Once the
		// generated attribute is removed from the CTAS target, preserve the
		// non-null insert contract with the type's default (for example,
		// DEFAULT 0 for integer columns). An explicit target declaration is
		// applied later by buildTableDefs and remains authoritative.
		if inheritedAutoIncr && defaultDef.Expr == nil && defaultDef.OriginString == "" {
			defaultDef, err = buildCTASDefaultForView(ctx, typ, nullAbility)
			if err != nil {
				return nil, nil, 0, err
			}
		}

		if err := validateIdentifier(ctx.GetContext(), bindCtx.headings[i]); err != nil {
			return nil, nil, 0, err
		}
		cols[i] = &plan.ColDef{
			Name: normalizeCTASColumnName(
				bindCtx.headings[i], bindCtx.headingProvenanceFor(i)),
			Alg:     plan.CompressType_Lz4,
			Typ:     typ,
			Default: defaultDef,
		}
	}
	// A copied source DEFAULT is bound in the source table's coordinate system,
	// while the CTAS result follows SELECT output order. Normalize that first;
	// buildTableDefs will perform the second, independent mapping from output
	// order to the final target order (which may prepend explicit columns).
	if err := remapCTASSourceDefaultsToOutput(
		ctx.GetContext(), cols, outputColumnProvenance, explicitTargetColumns,
	); err != nil {
		return nil, nil, 0, err
	}
	if !isPrepareStmt && executionProtocol == 0 {
		features, featureErr := plan.RequiredRemoteExpressionFeatures(query)
		if featureErr != nil {
			return nil, nil, 0, featureErr
		}
		if features.TimestampDatetimeResultContracts || features.DynamicTimeResultContracts {
			executionProtocol = defines.MORPCVersion122
		}
	}
	return cols, query, executionProtocol, nil
}

// remapCTASSourceDefaultsToOutput converts inherited source-table column
// references to SELECT-output positions. A source DEFAULT that refers to a
// source column not present in the output cannot be represented by the CTAS
// row schema; fail at DDL time instead of persisting a position that happens
// to name an unrelated result column.
func remapCTASSourceDefaultsToOutput(
	ctx context.Context,
	cols []*ColDef,
	provenance []OutputColumnProvenance,
	explicitTargetColumns map[string]struct{},
) error {
	sourceOutputPositions := make(map[int32]map[int32]int32)
	for outputPos, p := range provenance {
		if p.State != ProvenanceSingleSource || p.Source == nil {
			continue
		}
		positions := sourceOutputPositions[p.Source.RelPos]
		if positions == nil {
			positions = make(map[int32]int32)
			sourceOutputPositions[p.Source.RelPos] = positions
		}
		// If a source column is projected more than once, all copies carry the
		// same value. Keep the first output position for deterministic mapping.
		if _, exists := positions[p.Source.ColPos]; !exists {
			positions[p.Source.ColPos] = int32(outputPos)
		}
	}

	for outputPos, col := range cols {
		if col == nil || col.Default == nil || col.Default.Expr == nil ||
			outputPos >= len(provenance) {
			continue
		}
		// An explicit target declaration replaces the inherited source column
		// definition in buildTableDefs. Its default is therefore evaluated in the
		// target schema and must not be validated against the source SELECT output.
		if _, overridden := explicitTargetColumns[strings.ToLower(col.Name)]; overridden {
			continue
		}
		p := provenance[outputPos]
		if p.State != ProvenanceSingleSource || p.Source == nil {
			continue
		}
		positions := sourceOutputPositions[p.Source.RelPos]
		for _, refPos := range collectRefColPos(col.Default.Expr) {
			if _, ok := positions[refPos]; !ok {
				return moerr.NewInvalidInputf(ctx,
					"cannot inherit default for CTAS column '%s': source column position %d is not in the SELECT output",
					col.Name, refPos)
			}
		}
		if err := remapCTASDefaultSQL(ctx, col.Default, positions, cols); err != nil {
			return err
		}
		remapGeneratedColExprPositions(col.Default.Expr, positions)
	}
	return nil
}

type ctasDefaultNameVisitor struct {
	names map[string]string
}

func (v *ctasDefaultNameVisitor) Enter(expr tree.Expr) (tree.Expr, bool) {
	if name, ok := expr.(*tree.UnresolvedName); ok && name.NumParts == 1 {
		if target, found := v.names[strings.ToLower(name.ColName())]; found {
			return tree.NewUnresolvedColName(target), true
		}
	}
	return expr, false
}

func (v *ctasDefaultNameVisitor) Exit(expr tree.Expr) (tree.Expr, bool) {
	return expr, true
}

// Rewrite names simultaneously, using the bound reference's source position.
// Sequential string substitutions would corrupt swapped aliases and literals.
func remapCTASDefaultSQL(ctx context.Context, def *plan.Default, positions map[int32]int32, cols []*ColDef) error {
	names := make(map[string]string)
	var collect func(*plan.Expr)
	collect = func(expr *plan.Expr) {
		if expr == nil {
			return
		}
		switch e := expr.Expr.(type) {
		case *plan.Expr_Col:
			if e.Col != nil && e.Col.RelPos == 0 {
				if pos, ok := positions[e.Col.ColPos]; ok {
					names[strings.ToLower(e.Col.Name)] = cols[pos].Name
					e.Col.Name = cols[pos].Name
				}
			}
		case *plan.Expr_F:
			for _, arg := range e.F.Args {
				collect(arg)
			}
		case *plan.Expr_List:
			for _, arg := range e.List.List {
				collect(arg)
			}
		}
	}
	collect(def.Expr)
	if len(names) == 0 || def.OriginString == "" {
		return nil
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+def.OriginString, 1)
	if err != nil {
		return err
	}
	defer stmt.Free()
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		return moerr.NewInvalidInput(ctx, "invalid inherited default SQL")
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 {
		return moerr.NewInvalidInput(ctx, "invalid inherited default SQL")
	}
	expr, ok := clause.Exprs[0].Expr.Accept(&ctasDefaultNameVisitor{names: names})
	if !ok {
		return moerr.NewInvalidInput(ctx, "cannot rewrite inherited default SQL")
	}
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier())
	expr.Format(fmtCtx)
	def.OriginString = fmtCtx.String()
	return nil
}

// normalizeCTASColumnName keeps MatrixOne's lowercase identifier convention.
// Literal segments are supplied by the AST formatter; an apostrophe in an
// identifier is therefore never mistaken for a string delimiter.
func normalizeCTASColumnName(heading string, provenance headingProvenance) string {
	if len(provenance.parts) == 0 {
		return strings.ToLower(heading)
	}

	var result strings.Builder
	result.Grow(len(heading))
	for _, part := range provenance.parts {
		if part.literal {
			result.WriteString(part.text)
		} else {
			result.WriteString(strings.ToLower(part.text))
		}
	}
	return result.String()
}

func buildCTASDefaultForView(ctx CompilerContext, typ plan.Type, nullAbility bool) (*plan.Default, error) {
	defaultDef := &plan.Default{NullAbility: nullAbility}
	if nullAbility {
		return defaultDef, nil
	}

	originString, ok := ctasViewTypeDefaultOrigin(typ)
	if !ok {
		return defaultDef, nil
	}

	return buildCTASDefaultFromOrigin(ctx, typ, false, originString, "view default")
}

func buildCTASDefaultFromOrigin(
	ctx CompilerContext, typ plan.Type, nullAbility bool, originString string, colNameOrigin string,
	columns ...*ColDef,
) (*plan.Default, error) {
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, "select "+originString, 1)
	if err != nil {
		return nil, err
	}
	defer stmt.Free()
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		return nil, moerr.NewInternalError(ctx.GetContext(), "invalid CTAS type default expression")
	}
	selectClause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(selectClause.Exprs) != 1 {
		return nil, moerr.NewInternalError(ctx.GetContext(), "invalid CTAS type default expression")
	}

	bindCtx := ddlExpressionContext(ctx, ctx.GetContext())
	binder := NewDefaultBinder(bindCtx, nil, nil, typ, nil)
	if len(columns) > 0 {
		binder = NewDefaultBinderWithColumns(bindCtx, typ, columns)
	}
	// Attributed DECIMAL CTAS-inherited defaults bind target-free, the same
	// predicate as the CREATE/ALTER DEFAULT owner.
	if isAttributedDecimalPlanType(typ) {
		binder.baseBinder.suppressDefaultValueBindType = true
	}
	defaultExpr, err := binder.bindPersistedExpr(selectClause.Exprs[0].Expr, 0, false)
	if err != nil {
		return nil, err
	}
	if err = preservePersistedFormatCompatibility(ctx.GetContext(), defaultExpr); err != nil {
		return nil, err
	}
	if err = RequirePersistedIPFunctionProtocolForAuthoring(ctx.GetContext(), ctx.GetProcess(), defaultExpr); err != nil {
		return nil, err
	}
	if err = rejectJSONSearchInPersistedExpr(ctx.GetContext(), defaultExpr); err != nil {
		return nil, err
	}
	if exprHasLocalColumnRef(defaultExpr) {
		if err := requireExpressionDefaultProtocol(ctx.GetProcess()); err != nil {
			return nil, err
		}
	}
	srcExpr := defaultExpr
	defaultExpr, err = makePlan2AssignmentCastExprForColumn(ctx.GetContext(), defaultExpr, typ, colNameOrigin)
	if err != nil {
		return nil, err
	}
	// Attributed DECIMAL strict constant validation: a reparsed constant
	// negative default must validate identically to the original authoring.
	if err = validateUnsignedDecimalStrictConstantDefault(ctx.GetContext(), ctx.GetProcess(), typ, srcExpr, colNameOrigin); err != nil {
		return nil, err
	}
	defaultExpr, err = foldBoundConstant(bindCtx, DeepCopyExpr(defaultExpr), ctx.GetProcess())
	if err != nil {
		return nil, err
	}
	return &plan.Default{
		NullAbility:  nullAbility,
		Expr:         defaultExpr,
		OriginString: originString,
	}, nil
}

// A copied CTAS default is already bound. Rebind it only if a target type
// change makes that expression stale: rebinding an unchanged division under a
// different session precision would change the inherited default's value.
// The position/name check also verifies the final physical column order.
func finalizeCTASDefaults(ctx CompilerContext, cols []*ColDef) error {
	for _, col := range cols {
		if col.Default == nil || !exprHasLocalColumnRef(col.Default.Expr) {
			continue
		}
		if ctasBoundDefaultMatchesTarget(col, cols) {
			// CTAS persists a new schema even when it reuses a source binding.
			// Keep the same authoring admission checks as the rebind path.
			if err := preservePersistedFormatCompatibility(ctx.GetContext(), col.Default.Expr); err != nil {
				return err
			}
			if err := RequirePersistedIPFunctionProtocolForAuthoring(ctx.GetContext(), ctx.GetProcess(), col.Default.Expr); err != nil {
				return err
			}
			if err := rejectJSONSearchInPersistedExpr(ctx.GetContext(), col.Default.Expr); err != nil {
				return err
			}
			if err := requireExpressionDefaultProtocol(ctx.GetProcess()); err != nil {
				return err
			}
			updateCTASDefaultNullability(col.Default.Expr, cols)
			continue
		}
		bound, err := buildCTASDefaultFromOrigin(ctx, col.Typ,
			col.Default.NullAbility, col.Default.OriginString, col.Name, cols...)
		if err != nil {
			return err
		}
		col.Default = bound
	}
	return validateDefaultColumnDependencies(ctx.GetContext(), cols)
}

func ctasSameDefaultType(bound, target plan.Type) bool {
	// Table is catalog lineage, not part of an expression's value domain.
	// Bound defaults commonly have Table="" while resolved source columns
	// carry the source table name. Nullability is reconciled separately.
	return bound.Id == target.Id && bound.Width == target.Width &&
		bound.Scale == target.Scale && bound.AutoIncr == target.AutoIncr &&
		bound.Enumvalues == target.Enumvalues && bound.SameCollation(target) &&
		bound.PadSpace == target.PadSpace
}

func ctasBoundDefaultMatchesTarget(col *ColDef, cols []*ColDef) bool {
	if !ctasSameDefaultType(col.Default.Expr.Typ, col.Typ) {
		return false
	}
	var matches func(*plan.Expr) bool
	matches = func(expr *plan.Expr) bool {
		if expr == nil {
			return true
		}
		if ref := expr.GetCol(); ref != nil && ref.RelPos == 0 {
			pos := int(ref.ColPos)
			return pos >= 0 && pos < len(cols) && cols[pos] != nil &&
				strings.EqualFold(ref.Name, cols[pos].Name) &&
				ctasSameDefaultType(expr.Typ, cols[pos].Typ)
		}
		if f := expr.GetF(); f != nil {
			for _, arg := range f.Args {
				if !matches(arg) {
					return false
				}
			}
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				if !matches(item) {
					return false
				}
			}
		}
		return true
	}
	return matches(col.Default.Expr)
}

// A newly nullable operand can invalidate an ancestor's non-null annotation.
// Mark those ancestors nullable conservatively, without changing the copied
// function overload or its result precision. Tightening nullability needs no
// ancestor update because an existing nullable annotation remains safe.
func updateCTASDefaultNullability(expr *plan.Expr, cols []*ColDef) bool {
	if expr == nil {
		return false
	}
	if ref := expr.GetCol(); ref != nil && ref.RelPos == 0 {
		target := cols[ref.ColPos].Typ.NotNullable
		becameNullable := expr.Typ.NotNullable && !target
		expr.Typ.NotNullable = target
		return becameNullable
	}
	becameNullable := false
	if f := expr.GetF(); f != nil {
		for _, arg := range f.Args {
			becameNullable = updateCTASDefaultNullability(arg, cols) || becameNullable
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			becameNullable = updateCTASDefaultNullability(item, cols) || becameNullable
		}
	}
	if becameNullable {
		expr.Typ.NotNullable = false
	}
	return becameNullable
}

func ctasViewTypeDefaultOrigin(typ plan.Type) (string, bool) {
	if types.T(typ.Id).IsRune() {
		return "''", true
	}
	if isSetPlanType(&typ) {
		return "''", true
	}
	if isEnumPlanType(&typ) {
		elements, err := types.DecodeEnumMembers(typ.Enumvalues, typ.GetEnumEncoding())
		if err != nil || len(elements) == 0 {
			return "", false
		}
		return "'" + formatStrInSingleQuotes(elements[0]) + "'", true
	}

	switch types.T(typ.Id) {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64, types.T_bool, types.T_bit:
		return "0", true
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		if typ.Scale > 0 {
			return "0." + strings.Repeat("0", int(typ.Scale)), true
		}
		return "0", true
	case types.T_time:
		return "'00:00:00'", true
	case types.T_year:
		return "'0000'", true
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary:
		return "''", true
	default:
		return "", false
	}
}

func ctasExprCanBeNull(expr *Expr) bool {
	if !expr.Typ.NotNullable {
		return true
	}

	// MySQL CTAS creates nullable columns for explicit DATETIME casts, even
	// when the source expression is a non-NULL literal. Keep this CTAS-only
	// metadata rule separate from normal expression nullability propagation.
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" &&
		types.T(expr.Typ.Id) == types.T_datetime
}

func buildCreateView(stmt *tree.CreateView, ctx CompilerContext) (*Plan, error) {
	if stmt.Materialized {
		if err := validateMaterializedViewQuery(ctx.GetContext(), stmt.AsSource); err != nil {
			return nil, err
		}
	}
	viewName := stmt.Name.ObjectName
	if err := validateIdentifier(ctx.GetContext(), string(viewName)); err != nil {
		return nil, err
	}
	if stmt.Materialized && mvdefinition.IsStateName(string(viewName)) {
		return nil, moerr.NewNotSupportedf(ctx.GetContext(),
			"table name %s is reserved for materialized view state", viewName)
	}

	createView := &plan.CreateView{
		Replace:     stmt.Replace,
		IfNotExists: stmt.IfNotExists,
		TableDef: &TableDef{
			Name: string(viewName),
		},
	}

	// get database name
	if len(stmt.Name.SchemaName) == 0 {
		createView.Database = ""
	} else {
		createView.Database = string(stmt.Name.SchemaName)
	}
	if len(createView.Database) == 0 {
		createView.Database = ctx.DefaultDatabase()
	}

	snapshot := &Snapshot{TS: &timestamp.Timestamp{}}
	if IsSnapshotValid(ctx.GetSnapshot()) {
		snapshot = ctx.GetSnapshot()
	}

	if sub, err := ctx.GetSubscriptionMeta(createView.Database, snapshot); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create view in subscription database")
	}

	if stmt.Replace && !stmt.IfNotExists {
		ctx.SetBuildingAlterView(true, createView.Database, string(viewName))
		defer ctx.SetBuildingAlterView(false, "", "")
	}

	creationContext, err := restoredViewCreationContext(ctx, createView.Database, string(viewName))
	if err != nil {
		return nil, err
	}
	if stmt.Materialized && creationContext.GetLowerCaseTableNames() == 0 {
		return nil, moerr.NewNotSupported(creationContext.GetContext(), "materialized views do not support lower_case_table_names=0")
	}
	// Column inference binds and rewrites the SELECT tree in place. Materialized
	// view admission and refresh SQL must inspect the original AST, so keep the
	// source used for definition building isolated from view-column inference.
	viewSource := stmt.AsSource
	if stmt.Materialized {
		viewSource = DeepCopySelect(stmt.AsSource)
	}
	tableDef, err := genViewTableDef(
		creationContext, viewSource, stmt.ColNames, createView.Database, string(viewName), stmt.CheckOption, true)
	if err != nil {
		return nil, err
	}
	tableDef.ViewSql.View, err = preserveRestoredViewDefinition(ctx.GetContext(), createView.Database, string(viewName), tableDef.ViewSql.View)
	if err != nil {
		return nil, err
	}
	if err := validatePersistedTableIdentifiers(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	}

	createView.TableDef.Cols = tableDef.Cols
	createView.TableDef.ViewSql = tableDef.ViewSql
	createView.TableDef.Defs = tableDef.Defs
	if stmt.Materialized {
		if err := buildMaterializedViewDefinition(creationContext, stmt, createView); err != nil {
			return nil, err
		}
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_VIEW,
				Definition: &plan.DataDefinition_CreateView{
					CreateView: createView,
				},
			},
		},
	}, nil
}

func buildRefreshMaterializedView(stmt *tree.RefreshMaterializedView, ctx CompilerContext) (*Plan, error) {
	dbName := string(stmt.Name.SchemaName)
	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}
	viewName := string(stmt.Name.ObjectName)
	if dbName == "" {
		return nil, moerr.NewNoDB(ctx.GetContext())
	}
	_, def, err := ctx.Resolve(dbName, viewName, nil, nil)
	if err != nil {
		return nil, err
	}
	if def == nil {
		return nil, moerr.NewNoSuchTablef(ctx.GetContext(), "%s.%s", dbName, viewName)
	}
	if !IsMaterializedViewTableDef(def) {
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "%s.%s is not a materialized view", dbName, viewName)
	}
	if err = ValidateMaterializedViewSources(ctx, def); err != nil {
		return nil, err
	}
	definition, err := mvdefinition.FromTable(def)
	if err != nil {
		return nil, err
	}
	if definition.Timing != "demand" {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "manual REFRESH is only supported for materialized views created ON DEMAND")
	}
	return &Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
		DdlType: plan.DataDefinition_REFRESH_MATERIALIZED_VIEW,
		Definition: &plan.DataDefinition_RefreshMaterializedView{RefreshMaterializedView: &plan.RefreshMaterializedView{
			Database: dbName,
			Name:     viewName,
		}},
	}}}, nil
}

func materializedViewRefreshMethodName(method tree.MaterializedViewRefreshMethod) string {
	switch method {
	case tree.MaterializedViewRefreshFast:
		return "fast"
	case tree.MaterializedViewRefreshComplete:
		return "complete"
	default:
		return "force"
	}
}

func materializedViewRefreshTimingName(timing tree.MaterializedViewRefreshTiming) string {
	if timing == tree.MaterializedViewRefreshOnDemand {
		return "demand"
	}
	return "change"
}

// validateMaterializedViewSourceTable keeps MV registration limited to
// ordinary persistent tables. Views, external tables, temporary tables and
// catalog/special relations do not provide the ordinary-table CDC contract
// required to keep an asynchronously maintained result correct.
func validateMaterializedViewSourceTable(ctx CompilerContext, dbName, tableName string) error {
	_, def, err := ctx.Resolve(dbName, tableName, nil, nil)
	if err != nil {
		return err
	}
	if def == nil {
		return moerr.NewNoSuchTablef(ctx.GetContext(), "materialized view source table %q does not exist", tableName)
	}
	if IsMaterializedViewTableDef(def) {
		return moerr.NewNotSupportedf(ctx.GetContext(), "materialized view cannot use materialized view %s.%s as source", dbName, tableName)
	}
	if IsMaterializedViewStateTableDef(def) {
		return moerr.NewNotSupportedf(ctx.GetContext(), "materialized view cannot use internal materialized view state %s.%s as source", dbName, tableName)
	}
	if def.IsTemporary || def.TableType == catalog.SystemTemporaryTable {
		return moerr.NewNotSupportedf(ctx.GetContext(), "materialized view cannot use temporary table %s.%s as source", dbName, tableName)
	}
	if def.TableType != catalog.SystemOrdinaryRel {
		return moerr.NewNotSupportedf(ctx.GetContext(), "materialized view cannot use relation type %q for source %s.%s", def.TableType, dbName, tableName)
	}
	return nil
}

// IsMaterializedViewTableDef identifies the catalog relation kind, the
// authenticated definition envelope, or an exact persisted MATERIALIZED VIEW
// definition. Arbitrary user properties, comments, and CREATE SQL substrings
// have no ownership meaning.
func IsMaterializedViewTableDef(def *plan.TableDef) bool {
	if def == nil {
		return false
	}
	if def.TableType == catalog.SystemMaterializedRel || mvdefinition.PropertyValue(def, mvdefinition.Property) != "" {
		return true
	}
	// Ordinary tables carry CREATE SQL too. Only raw View relations are
	// legacy candidates for SQL classification; ordinary prepared reads must
	// not reparse their DDL on every execution.
	if def.TableType != catalog.SystemViewRel && def.TableType != "" {
		return false
	}
	return isExactMaterializedViewCreateSQL(def.Createsql) ||
		isExactMaterializedViewCreateSQL(mvdefinition.PropertyValue(def, catalog.SystemRelAttr_CreateSQL))
}

func isExactMaterializedViewCreateSQL(sql string) bool {
	if strings.TrimSpace(sql) == "" {
		return false
	}
	stmt, err := mysql.ParseOne(context.Background(), sql, 1)
	if err != nil {
		return false
	}
	defer stmt.Free()
	view, ok := stmt.(*tree.CreateView)
	return ok && view.Materialized
}

func IsMaterializedViewStateTableDef(def *plan.TableDef) bool {
	// The reserved name is only a CREATE/RENAME admission rule. Once a
	// relation has been resolved from the catalog, the presence of the owner
	// marker identifies a protected relation. Callers must still use
	// CanWrite/StateOwner to validate the marker; malformed or future owner
	// formats must fail closed rather than becoming ordinary tables.
	return def != nil && mvdefinition.PropertyValue(def, mvdefinition.OwnerProperty) != ""
}

func CanWriteMaterializedViewHiddenColumns(ctx context.Context, def *plan.TableDef) bool {
	return IsMaterializedViewTableDef(def) && mvdefinition.CanWrite(ctx, def)
}

func ValidateMaterializedViewSources(ctx CompilerContext, def *plan.TableDef) error {
	if IsMaterializedViewStateTableDef(def) {
		if !mvdefinition.CanWrite(ctx.GetContext(), def) {
			return mvdefinition.Invalid("internal state is accessible only to its owning refresh")
		}
		return nil
	}
	if !IsMaterializedViewTableDef(def) || mvdefinition.CanWrite(ctx.GetContext(), def) {
		return nil
	}
	d, err := mvdefinition.FromTable(def)
	if err != nil {
		return err
	}
	accountID, err := ctx.GetAccountId()
	if err != nil {
		return err
	}
	if accountID != d.AccountID {
		return mvdefinition.Invalid("account identity changed")
	}
	return d.ValidateSources(func(source mvdefinition.Source) (*plan.TableDef, error) {
		_, resolved, err := ctx.Resolve(source.Database, source.Name, ctx.GetSnapshot(), nil)
		return resolved, err
	})
}

func rejectMaterializedViewAlter(def *plan.TableDef) error {
	if IsMaterializedViewTableDef(def) || IsMaterializedViewStateTableDef(def) {
		return mvdefinition.Invalid("ALTER, RENAME and TRUNCATE require dropping and recreating the materialized view")
	}
	return nil
}

const materializedViewMarkerComment = "matrixone materialized view"

func materializedViewStateTableName(dbName, viewName string) string {
	digest := sha256.Sum256([]byte(strings.ToLower(dbName) + "\x00" + strings.ToLower(viewName)))
	return fmt.Sprintf("__mo_mv_state_%x", digest[:8])
}

type materializedViewIncrementalAggregate = mvdefinition.Aggregate
type materializedViewIncrementalGroup = mvdefinition.Group
type materializedViewIncrementalDescription = mvdefinition.Incremental
type materializedViewIncrementalBranch = mvdefinition.Branch

func materializedViewRefreshSQL(stmt *tree.Select) string {
	return tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier(), tree.WithPreserveBinaryHexLiterals())
}

func isMaterializedViewStar(expr tree.Expr) bool {
	name, ok := expr.(*tree.UnresolvedName)
	if ok {
		return name.Star
	}
	num, ok := expr.(*tree.NumVal)
	return ok && num.ValType == tree.P_star
}

func materializedViewSourceTable(expr tree.TableExpr) *tree.TableName {
	switch table := expr.(type) {
	case *tree.TableName:
		return table
	case *tree.AliasedTableExpr:
		return materializedViewSourceTable(table.Expr)
	case *tree.ParenTableExpr:
		return materializedViewSourceTable(table.Expr)
	case *tree.JoinTableExpr:
		if table.Right == nil && table.Cond == nil {
			return materializedViewSourceTable(table.Left)
		}
		return nil
	default:
		return nil
	}
}

// materializedViewSourceAlias follows the parser's degenerate JoinTableExpr
// wrapper for a single FROM item. The alias belongs to the AliasedTableExpr
// inside that wrapper, not necessarily to the top-level FROM node.
func materializedViewSourceAlias(expr tree.TableExpr) string {
	switch table := expr.(type) {
	case *tree.TableName:
		return string(table.ObjectName)
	case *tree.AliasedTableExpr:
		if table.As.Alias != "" {
			return string(table.As.Alias)
		}
		return materializedViewSourceAlias(table.Expr)
	case *tree.ParenTableExpr:
		return materializedViewSourceAlias(table.Expr)
	case *tree.JoinTableExpr:
		if table.Right == nil && table.Cond == nil {
			return materializedViewSourceAlias(table.Left)
		}
	}
	return ""
}

func materializedViewSourceTables(expr tree.TableExpr) ([]*tree.TableName, bool) {
	switch table := expr.(type) {
	case *tree.TableName:
		if table.AtTsExpr != nil {
			return nil, false
		}
		return []*tree.TableName{table}, true
	case *tree.AliasedTableExpr:
		return materializedViewSourceTables(table.Expr)
	case *tree.ParenTableExpr:
		return materializedViewSourceTables(table.Expr)
	case *tree.JoinTableExpr:
		if table.Right == nil && table.Cond == nil {
			return materializedViewSourceTables(table.Left)
		}
		left, ok := materializedViewSourceTables(table.Left)
		if !ok {
			return nil, false
		}
		right, ok := materializedViewSourceTables(table.Right)
		if !ok {
			return nil, false
		}
		return append(left, right...), true
	default:
		return nil, false
	}
}

const materializedViewMaxDirectInputs = mvdefinition.MaxSources

// Qualify every occurrence in the defining query, but schedule each source once.
func bindMaterializedViewSources(stmt *tree.Select, defaultDB string) ([]*tree.TableName, bool) {
	references, ok := materializedViewDefinitionSourceReferences(stmt)
	if !ok {
		return nil, false
	}
	sources := make([]*tree.TableName, 0, len(references))
	seen := make(map[string]struct{}, len(references))
	for _, source := range references {
		if source.SchemaName == "" {
			source.SchemaName = tree.Identifier(defaultDB)
		}
		source.ExplicitSchema = true
		key := materializedViewSourceKey(string(source.SchemaName), string(source.ObjectName))
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		sources = append(sources, source)
	}
	return sources, len(sources) > 0
}

// Keep every AST reference so callers can persist the defining database on
// aliases and self joins independently of the deduplicated source identities.
func materializedViewDefinitionSourceReferences(stmt *tree.Select) ([]*tree.TableName, bool) {
	if stmt == nil {
		return nil, false
	}
	clauses, unionAll := materializedViewUnionAllClauses(stmt.Select)
	if !unionAll || len(clauses) > materializedViewMaxDirectInputs {
		return nil, false
	}
	// A non-UNION SelectClause retains the existing direct FROM/JOIN support.
	isUnion := len(clauses) > 1
	sources := make([]*tree.TableName, 0, len(clauses))
	for _, clause := range clauses {
		if clause == nil || clause.From == nil || len(clause.From.Tables) == 0 {
			return nil, false
		}
		if isUnion && len(clause.From.Tables) != 1 {
			return nil, false
		}
		for _, expr := range clause.From.Tables {
			found, supported := materializedViewSourceTables(expr)
			if !supported || isUnion && len(found) != 1 {
				return nil, false
			}
			sources = append(sources, found...)
		}
	}
	return sources, len(sources) > 0
}

func buildSequenceTableDef(stmt *tree.CreateSequence, ctx CompilerContext, cs *plan.CreateSequence) error {
	typ, err := getTypeFromAst(ctx.GetContext(), stmt.Type)
	if err != nil {
		return err
	}
	cs.TableDef.Cols = SequenceColumns(typ)
	cs.TableDef.Pkey = sequencePrimaryKey()

	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemSequenceRel,
		},
		{
			Key:   catalog.SystemRelAttr_CreateSQL,
			Value: ctx.GetRootSql(),
		},
	}

	cs.TableDef.Defs = append(cs.TableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		},
	})
	return nil
}

// alterSequenceOptionSQL formats one sequence option node without its
// surrounding whitespace so the synthesized parts can be joined canonically.
func alterSequenceOptionSQL(node tree.NodeFormatter) string {
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL)
	node.Format(fmtCtx)
	return strings.TrimSpace(fmtCtx.String())
}

// AlterSequenceCreateSQLForCatalog renders the canonical CREATE SEQUENCE an
// ALTER leaves behind (#30679): rel_createsql and SHOW CREATE must never hold
// the raw ALTER text, and the stored statement must stay replayable. The
// ALTER text can only be canonicalized from the clauses the statement itself
// carries at plan time; options it does not name keep their stored values,
// which only execution can see.
func AlterSequenceCreateSQLForCatalog(stmt *tree.AlterSequence, database, tableName string) string {
	var parts []string
	if stmt.Type != nil {
		parts = append(parts, alterSequenceOptionSQL(stmt.Type))
	}
	if stmt.IncrementBy != nil {
		parts = append(parts, alterSequenceOptionSQL(stmt.IncrementBy))
	}
	if stmt.MinValue != nil {
		parts = append(parts, alterSequenceOptionSQL(stmt.MinValue))
	}
	if stmt.MaxValue != nil {
		parts = append(parts, alterSequenceOptionSQL(stmt.MaxValue))
	}
	if stmt.StartWith != nil {
		parts = append(parts, alterSequenceOptionSQL(stmt.StartWith))
	}
	if stmt.Cycle != nil {
		parts = append(parts, alterSequenceOptionSQL(stmt.Cycle))
	}
	nameCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
	nameCtx.WriteString("create sequence if not exists ")
	nameCtx.WriteIdentifier(tree.Identifier(database))
	nameCtx.WriteByte('.')
	nameCtx.WriteIdentifier(tree.Identifier(tableName))
	createSQL := nameCtx.String()
	if len(parts) > 0 {
		createSQL += " " + strings.Join(parts, " ")
	}
	return createSQL
}

// AlterSequenceEffectiveDefinition carries the validated effective
// definition of an ALTER SEQUENCE exactly as execution persists it (#30679;
// v12-review F2): type, increment, bounds, effective start and cycle. The
// catalog text synthesized from it is complete — replaying it recreates a
// sequence with exactly this definition. Numeric clauses are formatted in
// the type's numeric domain by the caller, identical to the persisted row.
type AlterSequenceEffectiveDefinition struct {
	TypeSQL   string // canonical type keyword(s), e.g. "bigint", "int unsigned"
	Increment int64
	MinValue  string
	MaxValue  string
	Start     string
	Cycle     bool
}

// AlterSequenceEffectiveCreateSQL renders the canonical complete CREATE
// SEQUENCE of one validated effective ALTER definition for rel_createsql
// and SHOW CREATE consumers: every clause is present with its effective
// value, not only the clauses the ALTER statement named.
func AlterSequenceEffectiveCreateSQL(database, tableName string, def AlterSequenceEffectiveDefinition) string {
	nameCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
	nameCtx.WriteString("create sequence if not exists ")
	nameCtx.WriteIdentifier(tree.Identifier(database))
	nameCtx.WriteByte('.')
	nameCtx.WriteIdentifier(tree.Identifier(tableName))
	var sb strings.Builder
	sb.WriteString(nameCtx.String())
	fmt.Fprintf(&sb, " as %s increment by %d minvalue %s maxvalue %s start with %s",
		def.TypeSQL, def.Increment, def.MinValue, def.MaxValue, def.Start)
	if def.Cycle {
		sb.WriteString(" cycle")
	} else {
		sb.WriteString(" no cycle")
	}
	return sb.String()
}

// SequenceColumns describes the single metadata row shared by CREATE and ALTER.
func SequenceColumns(typ plan.Type) []*plan.ColDef {
	cols := make([]*plan.ColDef, len(Sequence_cols_name))
	for i, name := range Sequence_cols_name {
		columnType := typ
		switch i {
		case 4:
			columnType = plan.Type{Id: int32(types.T_int64)}
		case 5, 6:
			columnType = plan.Type{Id: int32(types.T_bool)}
		}
		cols[i] = &plan.ColDef{
			Name: name, Alg: plan.CompressType_Lz4, Typ: columnType,
			Primary: i == 4, Default: &plan.Default{NullAbility: true},
		}
	}
	return cols
}

func sequencePrimaryKey() *PrimaryKeyDef {
	return &PrimaryKeyDef{Names: []string{Sequence_cols_name[4]}, PkeyColName: Sequence_cols_name[4]}
}

func buildAlterSequenceTableDef(stmt *tree.AlterSequence, ctx CompilerContext, as *plan.AlterSequence) error {
	// Existence and the inherited type depend on the generation at execution.
	if stmt.Type != nil {
		typ, err := getTypeFromAst(ctx.GetContext(), stmt.Type.Type)
		if err != nil {
			return err
		}
		as.TableDef.Cols = SequenceColumns(typ)
	}
	as.TableDef.Pkey = sequencePrimaryKey()

	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemSequenceRel,
		},
		{
			// #30679: never persist the raw ALTER text; rel_createsql must
			// replay as a CREATE SEQUENCE after a successful ALTER.
			Key:   catalog.SystemRelAttr_CreateSQL,
			Value: AlterSequenceCreateSQLForCatalog(stmt, as.GetDatabase(), as.TableDef.GetName()),
		},
	}

	as.TableDef.Defs = append(as.TableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		},
	})
	return nil

}

func buildDropSequence(stmt *tree.DropSequence, ctx CompilerContext) (*Plan, error) {
	dropSequence := &plan.DropSequence{
		IfExists: stmt.IfExists,
	}
	if len(stmt.Names) != 1 {
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "drop multiple (%d) Sequence in one statement", len(stmt.Names))
	}
	dropSequence.Database = string(stmt.Names[0].SchemaName)
	if dropSequence.Database == "" {
		dropSequence.Database = ctx.DefaultDatabase()
	}
	dropSequence.Table = string(stmt.Names[0].ObjectName)

	obj, tableDef, err := ctx.Resolve(dropSequence.Database, dropSequence.Table, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil || tableDef.TableType != catalog.SystemSequenceRel {
		if !dropSequence.IfExists {
			return nil, moerr.NewNoSuchSequence(ctx.GetContext(), dropSequence.Database, dropSequence.Table)
		}
		dropSequence.Table = ""
	}
	if obj != nil && obj.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot drop sequence in subscription database")
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_SEQUENCE,
				Definition: &plan.DataDefinition_DropSequence{
					DropSequence: dropSequence,
				},
			},
		},
	}, nil
}

func buildAlterSequence(stmt *tree.AlterSequence, ctx CompilerContext) (*Plan, error) {
	if stmt.Type == nil && stmt.IncrementBy == nil && stmt.MaxValue == nil && stmt.MinValue == nil && stmt.StartWith == nil && stmt.Cycle == nil {
		return nil, moerr.NewSyntaxErrorf(ctx.GetContext(), "synatx error, %s has nothing to alter", string(stmt.Name.ObjectName))
	}

	alterSequence := &plan.AlterSequence{
		IfExists: stmt.IfExists,
		TableDef: &TableDef{
			Name: string(stmt.Name.ObjectName),
		},
	}
	// Get database name.
	if len(stmt.Name.SchemaName) == 0 {
		alterSequence.Database = ctx.DefaultDatabase()
	} else {
		alterSequence.Database = string(stmt.Name.SchemaName)
	}

	if sub, err := ctx.GetSubscriptionMeta(alterSequence.Database, nil); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter sequence in subscription database")
	}

	err := buildAlterSequenceTableDef(stmt, ctx, alterSequence)
	if err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_SEQUENCE,
				Definition: &plan.DataDefinition_AlterSequence{
					AlterSequence: alterSequence,
				},
			},
		},
	}, nil
}

func buildCreateSequence(stmt *tree.CreateSequence, ctx CompilerContext) (*Plan, error) {
	// Sequences historically support names beyond the table identifier length limit.
	if err := validateIdentifierEncoding(ctx.GetContext(), string(stmt.Name.ObjectName)); err != nil {
		return nil, err
	}
	createSequence := &plan.CreateSequence{
		IfNotExists: stmt.IfNotExists,
		TableDef: &TableDef{
			Name: string(stmt.Name.ObjectName),
		},
	}
	// Get database name.
	if len(stmt.Name.SchemaName) == 0 {
		createSequence.Database = ctx.DefaultDatabase()
	} else {
		createSequence.Database = string(stmt.Name.SchemaName)
	}

	if sub, err := ctx.GetSubscriptionMeta(createSequence.Database, nil); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create sequence in subscription database")
	}

	err := buildSequenceTableDef(stmt, ctx, createSequence)
	if err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_SEQUENCE,
				Definition: &plan.DataDefinition_CreateSequence{
					CreateSequence: createSequence,
				},
			},
		},
	}, nil
}

// preserveIndexSessionVars re-attaches algo_params.session_vars from the source
// table def onto a freshly-built CLONE/LIKE plan's matching index defs.
// ConstructCreateTableSQL rebuilds each index from its flat options only and
// drops session_vars (it isn't an index option), so without this the clone (the
// restore mechanism) loses the captured build-time vars — e.g.
// kmeans_train_percent — that the background restore reindex needs to reproduce
// the original build instead of falling back to defaults.
func preserveIndexSessionVars(p *Plan, src *plan.TableDef) error {
	if p == nil || src == nil {
		return nil
	}
	ct := p.GetDdl().GetCreateTable()
	if ct == nil || ct.GetTableDef() == nil {
		return nil
	}
	for _, ni := range ct.GetTableDef().Indexes {
		for _, si := range src.Indexes {
			if si.IndexName != ni.IndexName || si.IndexAlgoTableType != ni.IndexAlgoTableType {
				continue
			}
			sv, err := catalog.IndexParamsSessionVars(si.IndexAlgoParams)
			if err != nil {
				return err
			}
			if len(sv) == 0 {
				break // source carries no session_vars — nothing to preserve
			}
			flat, err := catalog.IndexParamsStringToMap(ni.IndexAlgoParams)
			if err != nil {
				return err
			}
			merged, err := catalog.IndexParamsMapToJsonStringWithSessionVars(flat, sv)
			if err != nil {
				return err
			}
			ni.IndexAlgoParams = merged
			break
		}
	}
	return nil
}

// CREATE groups indexes by kind, while ALTER appends them in statement order.
// Partition routing pairs hidden relations by position in SchemaExtra.IndexTables.
func alignPartitionIndexTables(ctx context.Context, child *plan.CreateTable, parentIndexes []*plan.IndexDef) error {
	indexes := child.TableDef.Indexes
	if len(indexes) != len(parentIndexes) || len(indexes) != len(child.IndexTables) {
		return moerr.NewInternalError(ctx, "partition and parent have different numbers of index tables")
	}
	type indexPart struct{ name, role string }
	type physicalIndex struct {
		index *plan.IndexDef
		table *TableDef
	}
	parts := make(map[indexPart]physicalIndex, len(indexes))
	for i, index := range indexes {
		parts[indexPart{index.IndexName, index.IndexAlgoTableType}] = physicalIndex{index, child.IndexTables[i]}
	}
	for i, index := range parentIndexes {
		key := indexPart{index.IndexName, index.IndexAlgoTableType}
		part, ok := parts[key]
		if !ok {
			return moerr.NewInternalErrorf(ctx, "partition is missing parent index %q component %q", key.name, key.role)
		}
		indexes[i], child.IndexTables[i] = part.index, part.table
		delete(parts, key)
	}
	return nil
}

// preserveChecksForCreateLike installs deep copies of the source table's
// structured CHECK metadata after the LIKE table skeleton has been rebuilt.
// OriginSql is formatted for the source table's creation SQL mode, so it must
// not be reparsed in the LIKE session's mode.
func preserveChecksForCreateLike(ctx context.Context, p *Plan, src *plan.TableDef) error {
	if p == nil || src == nil || len(src.Checks) == 0 {
		return nil
	}
	ct := p.GetDdl().GetCreateTable()
	if ct == nil || ct.GetTableDef() == nil {
		return nil
	}
	// the copies stay bound to the source's column types (see
	// adaptReplayedExpr)
	changes := columnTypeChanges(src.Cols, ct.GetTableDef().Cols)
	dstChecks := make([]*plan.CheckDef, len(src.Checks))
	for i, srcCheck := range src.Checks {
		dstChecks[i] = deepCopyCheckDef(srcCheck)
		var err error
		if dstChecks[i].Check, err = adaptReplayedExpr(ctx, dstChecks[i].Check, changes, nil); err != nil {
			return err
		}
	}
	ct.GetTableDef().Checks = dstChecks
	return nil
}

func bindLegacyChecks(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	sqlMode string,
) ([]*plan.CheckDef, bool, error) {
	binding := function.WithPersistedRadixBinding(ctx.GetContext(), true)
	stmt, err := parsers.ParseOneWithSQLMode(
		ctx.GetContext(),
		dialect.MYSQL,
		tableDef.Createsql,
		ctx.GetLowerCaseTableNames(),
		sqlMode,
	)
	if err != nil {
		return nil, false, err
	}
	defer stmt.Free()

	if _, ok := stmt.(*tree.CloneTable); ok {
		// CLONE stores provenance SQL; structured constraints are already persisted.
		return nil, true, nil
	}
	createStmt, ok := stmt.(*tree.CreateTable)
	if !ok {
		return nil, true, moerr.NewInvalidInput(
			ctx.GetContext(),
			"legacy CHECK metadata is not a CREATE TABLE statement",
		)
	}

	scratch := &plan.TableDef{
		Name: tableDef.Name,
		Cols: tableDef.Cols,
	}
	for _, def := range createStmt.Defs {
		switch typedDef := def.(type) {
		case *tree.CheckIndex:
			if !typedDef.Enforced {
				return nil, true, moerr.NewNotSupported(
					ctx.GetContext(),
					"NOT ENFORCED CHECK constraints",
				)
			}
			if err := bindCheckDef(ctx, binding, scratch, typedDef.ConstraintSymbol, typedDef.Expr, -1, 0); err != nil {
				return nil, true, err
			}
		case *tree.ColumnTableDef:
			columnPos := -1
			for _, attr := range typedDef.Attributes {
				check, ok := attr.(*tree.AttributeCheckConstraint)
				if !ok {
					continue
				}
				// CREATE SQL can be stale after an earlier ALTER, but columns
				// without a column-level CHECK are irrelevant to recovery. Resolve
				// the catalog position only when this column owns a CHECK.
				if columnPos == -1 {
					columnPos = slices.IndexFunc(
						tableDef.Cols,
						func(col *plan.ColDef) bool { return col.Name == typedDef.Name.ColName() },
					)
					if columnPos == -1 {
						return nil, true, moerr.NewInvalidInputf(
							ctx.GetContext(),
							"legacy CHECK column '%s' does not exist",
							typedDef.Name.ColNameOrigin(),
						)
					}
				}
				if !check.Enforced {
					return nil, true, moerr.NewNotSupported(
						ctx.GetContext(),
						"NOT ENFORCED CHECK constraints",
					)
				}
				if err := bindCheckDef(ctx, binding, scratch, check.Name, check.Expr, columnPos, 0); err != nil {
					return nil, true, err
				}
			}
		}
	}
	return scratch.Checks, true, nil
}

func equalCheckDefs(left, right []*plan.CheckDef) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !proto.Equal(left[i], right[i]) {
			return false
		}
	}
	return true
}

// recoverLegacyChecks rebuilds structured CHECK metadata for
// pre-upgrade tables, whose catalog rows contain only the original CREATE SQL.
// The old catalog did not record the creating SQL mode, so recovery must not
// silently choose between two valid but semantically different parses.
func recoverLegacyChecks(ctx CompilerContext, tableDef *plan.TableDef) error {
	if tableDef == nil || len(tableDef.Checks) > 0 || tableDef.Createsql == "" ||
		(tableDef.TableType == catalog.SystemExternalRel || tableDef.TableType == catalog.SystemViewRel) ||
		!strings.Contains(strings.ToUpper(tableDef.Createsql), "CHECK") {
		return nil
	}

	var canonicalChecks []*plan.CheckDef
	var firstParseErr error
	var firstBindErr error
	parsedModes := 0
	successfulModes := 0
	for _, sqlMode := range mysql.ParserSQLModeCombinations() {
		checks, parsed, err := bindLegacyChecks(ctx, tableDef, sqlMode)
		if !parsed {
			if firstParseErr == nil {
				firstParseErr = err
			}
			continue
		}
		parsedModes++
		if err != nil {
			if firstBindErr == nil {
				firstBindErr = err
			}
			continue
		}
		if successfulModes == 0 {
			canonicalChecks = checks
		} else if !equalCheckDefs(canonicalChecks, checks) {
			return moerr.NewInvalidInput(
				ctx.GetContext(),
				"cannot recover legacy CHECK constraints with ambiguous SQL mode",
			)
		}
		successfulModes++
	}

	switch {
	case successfulModes > 0 && firstBindErr != nil:
		return moerr.NewInvalidInput(
			ctx.GetContext(),
			"cannot recover legacy CHECK constraints with ambiguous SQL mode",
		)
	case successfulModes > 0:
		tableDef.Checks = canonicalChecks
	case parsedModes > 0:
		return firstBindErr
	default:
		return firstParseErr
	}
	return nil
}

// marshalExternalTableParam publishes the CREATE EXTERNAL TABLE source param
// into catalog metadata. The serialized payload must never carry a
// non-reconstructible expression interface: UpdateExpr.Expr (and the load
// column-list entries) hold tree.Expr values that encoding/json cannot decode
// back, and InitNullMap keeps row-variable wrapper assignments attached to
// the statement so LOAD replans can rebind them. Scans and SHOW CREATE
// re-derive every usable option from the serialized reader options and the
// NullMap this payload keeps, so the statement keeps its expressions and the
// property strips them on a copy.
func marshalExternalTableParam(param *tree.ExternParam) (string, error) {
	if err := ValidateExternalMCAPOptions(param.Ctx, param); err != nil {
		return "", err
	}
	copied := *param
	if param.HasMCAPOptions() {
		// Persist the user source, never a resolved Stage or execution handle.
		copied.Filepath = GetFilePathFromParam(param)
		if strings.HasPrefix(copied.Filepath, stage.STAGE_PROTOCOL+"://") {
			copied.ScanType = tree.INFILE
		}
		copied.StageFilepath = ""
		copied.S3Param = nil
		copied.FileService = nil
		copied.Ctx = nil
		copied.FileSize = 0
		copied.FileStartOff = 0
		copied.Format = tree.MCAP
	}
	if copied.HiveStageAccountID != nil {
		// Old coordinators and readers reject the unknown option rather than
		// rebinding a publisher's Stage in another account.
		copied.Option = append(slices.Clone(copied.Option), "hive_stage_version", "1")
	}
	if param.Tail != nil {
		copiedTail := *param.Tail
		copiedTail.ColumnList = nil
		if len(copiedTail.Assignments) > 0 {
			assignments := make(tree.UpdateExprs, len(copiedTail.Assignments))
			for i, assignment := range copiedTail.Assignments {
				if assignment == nil {
					continue
				}
				copiedAssignment := *assignment
				copiedAssignment.Expr = nil
				assignments[i] = &copiedAssignment
			}
			copiedTail.Assignments = assignments
		}
		copied.Tail = &copiedTail
	}
	payload, err := json.Marshal(&copied)
	if err != nil {
		return "", err
	}
	return string(payload), nil
}

// prepareCreateLikeSource validates and owns source metadata before any
// destination planning. Prepared cross-account clones use the same source
// checks without probing destination metadata in the caller's account.
func prepareCreateLikeSource(
	ctx CompilerContext, tableDef *TableDef, snapshot *Snapshot, sub *SubscriptionMeta, dbName, tblName string,
) (*TableDef, bool, error) {
	if err := validateTableIndexDefinitions(tableDef); err != nil {
		return nil, false, err
	}
	tableDef = DeepCopyTableDef(tableDef, true)
	if sub == nil {
		if err := reconcileIndexVisibility(ctx, tableDef.TblId, tableDef, snapshot); err != nil {
			return nil, false, err
		}
	}
	hadStructuredChecks := len(tableDef.Checks) > 0
	if err := recoverLegacyChecks(ctx, tableDef); err != nil {
		return nil, false, err
	}
	recoveredLegacyChecks := !hadStructuredChecks && len(tableDef.Checks) > 0
	if len(tableDef.Checks) > 0 {
		if err := requireCheckConstraintProtocol(ctx.GetContext(), ctx.GetProcess()); err != nil {
			return nil, false, err
		}
	}
	if tableDef.TableType == catalog.SystemViewRel ||
		tableDef.TableType == catalog.SystemExternalRel ||
		tableDef.TableType == catalog.SystemSequenceRel {
		isIceberg, err := IsIcebergTableDef(ctx.GetContext(), tableDef)
		if err != nil {
			return nil, false, err
		}
		if isIceberg {
			return nil, false, moerr.NewInvalidInputf(ctx.GetContext(), "cannot create table like Iceberg table mapping %s.%s", dbName, tblName)
		}
		return nil, false, moerr.NewInternalErrorf(ctx.GetContext(), "%s.%s is not BASE TABLE", dbName, tblName)
	}
	return tableDef, recoveredLegacyChecks, nil
}

func buildCreateTable(
	ctx CompilerContext,
	stmt *tree.CreateTable,
	cloneStmt *tree.CloneTable,
	isPrepareStmt bool,
) (*Plan, error) {
	tableName := string(stmt.Table.ObjectName)
	stateDatabase := string(stmt.Table.SchemaName)
	if stateDatabase == "" {
		stateDatabase = ctx.DefaultDatabase()
	}
	if _, internalState := mvdefinition.GetStateCreation(ctx.GetContext(), stateDatabase, tableName); mvdefinition.IsStateName(tableName) && !internalState {
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "table name %s is reserved for materialized view state", tableName)
	}
	if err := validateCreateTableIdentifier(ctx, tableName); err != nil {
		return nil, err
	}
	if err := validateTableDefinitionIdentifiers(ctx.GetContext(), stmt.Defs); err != nil {
		return nil, err
	}

	if stmt.IsAsLike {
		var err error
		oldTable := stmt.LikeTableName
		newTable := stmt.Table
		tblName := string(oldTable.ObjectName)
		dbName := string(oldTable.SchemaName)

		snapshot := ctx.GetSnapshot()

		if dbName, err = databaseIsValid(getSuitableDBName(dbName, ""), ctx, snapshot); err != nil {
			return nil, err
		}

		// check if the database is a subscription
		sub, err := ctx.GetSubscriptionMeta(dbName, snapshot)
		if err != nil {
			return nil, err
		}
		previousSubscription := ctx.GetQueryingSubscription()
		if sub != nil {
			ctx.SetQueryingSubscription(sub)
			defer func() {
				ctx.SetQueryingSubscription(previousSubscription)
			}()
		}

		_, tableDef, err := ctx.Resolve(dbName, tblName, snapshot, nil)
		if err != nil {
			return nil, err
		}
		if tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
		}
		// IndexDef.Visible is ambiguous for pre-upgrade tables. Resolve the
		// authoritative catalog value before CREATE TABLE LIKE/CLONE serializes
		// a local source definition and asks the normal CREATE planner to rebuild
		// it. A subscription definition belongs to the publisher, whose catalog
		// is not available through this compiler context.
		tableDef, recoveredLegacyChecks, err := prepareCreateLikeSource(ctx, tableDef, snapshot, sub, dbName, tblName)
		if err != nil {
			return nil, err
		}

		tableDef.Name = string(newTable.ObjectName)
		tableDef.DbName = string(newTable.SchemaName)
		if len(tableDef.DbName) == 0 {
			tableDef.DbName = ctx.DefaultDatabase()
		}
		tableDef.IsTemporary = stmt.Temporary

		parentID, partitionLike := ctx.GetContext().Value(partitionservice.LikeParentIDKey{}).(uint64)
		restoreReplay := preserveCheckNamesForRestore(ctx, cloneStmt)
		if partitionLike {
			if tableDef.TblId != parentID || !features.IsPartitioned(tableDef.FeatureFlag) {
				return nil, moerr.NewInternalErrorf(ctx.GetContext(), "partition LIKE source %s.%s does not match parent %d", dbName, tblName, parentID)
			}
			// A physical child shares its parent's CHECK names and has no partitions of its own.
			tableDef.Partition = nil
		} else if !restoreReplay {
			// Public LIKE regenerates CHECK names to avoid schema-wide name collisions.
			renameCheckConstraintsForClone(tableDef)
		}

		// CHECK expressions are stored in source-session SQL syntax. Exclude them
		// from the temporary SQL skeleton because the rewrite parser uses the
		// current/default SQL mode, then restore the structured metadata below.
		likeSkeletonDef := normalizeLegacyTextCollationForCreateLike(tableDef)
		if sub != nil {
			ctx.SetQueryingSubscription(previousSubscription)
		}
		_, newStmt, err := constructCreateTableSQL(
			ctx,
			likeSkeletonDef,
			snapshot,
			true,
			cloneStmt,
			recoveredLegacyChecks,
			sub,
			false, *parserSQLModeFromContext(ctx), nil, nil, nil,
		)
		if err != nil {
			return nil, err
		}
		if stmtLike, ok := newStmt.(*tree.CreateTable); ok {
			// The subscription binding belongs to the LIKE source only. The
			// rewritten statement names the local target, so plan it with the
			// caller's subscription context instead of the publisher binding.
			// ConstructCreateTableSQL emits a bare `CREATE TABLE ...` without the
			// IF NOT EXISTS clause, so propagate the original flag. Otherwise
			// `CREATE TABLE IF NOT EXISTS T LIKE S` errors with "table already
			// exists" when T exists instead of being a no-op (issue #25119).
			stmtLike.IfNotExists = stmt.IfNotExists
			// The SQL skeleton describes the source columns, but its expression
			// text must not be rebound under the cloning session's settings.
			originalCtx := ctx.GetContext()
			replayCtx := WithPersistedDDLReplay(originalCtx, tableDef, tableDef)
			if replay := ddlReplayForTable(replayCtx, tableDef.Name); replay != nil {
				// A physical CLONE reconstructs the resolved source's exact
				// storage layout from catalog metadata. TABLE and DATABASE
				// CLONE have no user-supplied column or key declarations, so
				// the private CREATE can carry existing auto-increment tails.
				if cloneStmt != nil || partitionLike || restoreReplay {
					replay.retainForeignKeyLayout = true
					replay.allowedAutoIncrementTails = autoIncrementTailColumns(tableDef)
				}
				if cloneStmt != nil || partitionLike {
					// A clone copies the source's data objects, and a
					// partition stores its rows as its parent does, so each
					// column keeps the source's exact storage type.
					replay.exactStorage = true
				} else {
					// Plain LIKE declares a new table: its short CHAR /
					// VARCHAR columns follow this session's
					// map_short_char_type, in either direction.
					replay.declaresAnew = true
				}
			}
			ctx.SetContext(replayCtx)
			p, err := func() (*Plan, error) {
				defer ctx.SetContext(originalCtx)
				return buildCreateTable(ctx, stmtLike, nil, isPrepareStmt)
			}()
			if err != nil {
				return nil, err
			}
			if tableDef.EnumUnsupportedDefault != nil {
				// The parser skeleton uses a supported default; retain the source
				// table's durable default after its columns have been reconstructed.
				definition := p.GetDdl().GetCreateTable().TableDef
				definition.DefaultCharset = 0
				definition.CollationVersion = 0
				definition.EnumUnsupportedDefault = plan.CloneEnumUnsupportedDefault(tableDef.EnumUnsupportedDefault)
			}
			// ConstructCreateTableSQL above rebuilds each index from its flat
			// options only (session_vars is not an index option), so re-attach the
			// source's algo_params.session_vars onto the clone — otherwise the
			// restore reindex loses the captured build-time vars (e.g.
			// kmeans_train_percent) and falls back to defaults.
			if err := preserveIndexSessionVars(p, tableDef); err != nil {
				return nil, err
			}
			// The skeleton contains the final names: ordinary LIKE/CLONE has
			// regenerated names, while restore retains the source identities.
			// Reattaching the pre-rewrite tableDef here would undo that choice
			// for data-branch clones and recreate schema-wide name collisions.
			if err := preserveChecksForCreateLike(ctx.GetContext(), p, likeSkeletonDef); err != nil {
				return nil, err
			}
			if partitionLike {
				if err := alignPartitionIndexTables(ctx.GetContext(), p.GetDdl().GetCreateTable(), tableDef.Indexes); err != nil {
					return nil, err
				}
			}
			if (cloneStmt != nil || partitionLike) && features.IsSchemaEvolved(tableDef.FeatureFlag) {
				if err := preserveEvolvedCloneLayout(ctx.GetContext(), p.GetDdl().GetCreateTable().TableDef, tableDef, tblName); err != nil {
					return nil, err
				}
			}
			return p, nil
		}

		return nil, moerr.NewInternalError(ctx.GetContext(), "rewrite for create table like failed")
	}

	createTable := &plan.CreateTable{
		IfNotExists: stmt.IfNotExists,
		Temporary:   stmt.Temporary,
		TableDef: &TableDef{
			Name: string(stmt.Table.ObjectName),
		},
	}

	if stmt.PartitionOption != nil {
		createTable.RawSQL = canonicalCreateTableSQL(stmt)
		createTable.TableDef.FeatureFlag |= features.Partitioned
	}

	// get database name
	if len(stmt.Table.SchemaName) == 0 {
		createTable.Database = ctx.DefaultDatabase()
	} else {
		createTable.Database = string(stmt.Table.SchemaName)
	}

	if stmt.Temporary && stmt.PartitionOption != nil {
		return nil, moerr.NewPartitionNoTemporary(ctx.GetContext())
	}

	if sub, err := ctx.GetSubscriptionMeta(createTable.Database, nil); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create table in subscription database")
	}

	// set tableDef
	var err error
	var asSelectCols []*ColDef
	var asSelectQuery *Query
	if stmt.IsAsSelect {
		private := *stmt
		var pages []*tree.Select
		private.AsSource, pages = DeepCopyCTASSource(stmt.AsSource)
		stmt = &private
		explicitTargetColumns := make(map[string]struct{})
		for _, item := range stmt.Defs {
			if colDef, ok := item.(*tree.ColumnTableDef); ok && colDef.Name != nil {
				explicitTargetColumns[strings.ToLower(colDef.Name.ColName())] = struct{}{}
			}
		}
		storageCtx := withRuneRemap(ctx, createTable.Database, createsExternalTable(stmt))
		if asSelectCols, asSelectQuery, createTable.CtasExecutionProtocolVersion, err = genAsSelectCols(
			ctx, storageCtx, stmt.AsSource, pages, isPrepareStmt, explicitTargetColumns,
		); err != nil {
			return nil, err
		}
	}

	if stmt.Param != nil && stmt.Param.HiveTable != nil {
		stmt, err = bindHiveAlias(ctx, stmt)
		if err != nil {
			return nil, err
		}
	}
	if err = buildTableDefs(stmt, ctx, createTable, asSelectCols, isPrepareStmt); err != nil {
		return nil, err
	}
	// The catalog stores MEDIUMINT using the existing 32-bit OIDs plus Width=24.
	// Old CNs can deserialize that metadata but do not enforce the narrower write
	// domain; bf16/float16/float8/float4/vecf8/vecf4 OIDs are unknown to them.
	// Only author the schema after the cluster protocol fence opens.
	for _, col := range createTable.TableDef.Cols {
		if err = requireMediumIntProtocolForAuthoring(
			ctx.GetContext(), ctx.GetProcess(), col.Typ); err != nil {
			return nil, err
		}
	}

	// set option
	seenAutoIDCache := false
	for _, option := range stmt.Options {
		switch opt := option.(type) {
		case *tree.TableOptionProperties:
			properties := make([]*plan.Property, len(opt.Preperties))
			for idx, property := range opt.Preperties {
				if mvdefinition.IsReservedProperty(property.Key) {
					return nil, moerr.NewInvalidInput(ctx.GetContext(), "materialized view properties are reserved")
				}
				properties[idx] = &plan.Property{
					Key:   property.Key,
					Value: property.Value,
				}
			}
			createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: properties,
					},
				},
			})
		// todo confirm: option data store like this?
		case *tree.TableOptionComment:
			if getNumOfCharacters(opt.Comment) > maxLengthOfTableComment {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "comment for field '%s' is too long", createTable.TableDef.Name)
			}

			properties := []*plan.Property{
				{
					Key:   catalog.SystemRelAttr_Comment,
					Value: opt.Comment,
				},
			}
			createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: properties,
					},
				},
			})
		case *tree.TableOptionAutoIDCache:
			if seenAutoIDCache {
				return nil, moerr.NewInvalidInput(ctx.GetContext(), "AUTO_ID_CACHE specified more than once")
			}
			seenAutoIDCache = true
			if opt.Value > incrservice.MaxAutoIDCache {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "AUTO_ID_CACHE must be between 0 and %d", incrservice.MaxAutoIDCache)
			}
			if opt.Value != 0 && !tableHasAutoIncrementColumn(createTable.TableDef) {
				return nil, moerr.NewInvalidInput(ctx.GetContext(), "AUTO_ID_CACHE requires an AUTO_INCREMENT column")
			}
			createTable.TableDef.AutoIdCache = opt.Value
		case *tree.TableOptionAutoIncrement:
			if opt.Value != 0 {
				createTable.TableDef.AutoIncrOffset = autoIncrementValueToOffset(opt.Value)
			}

		// these table options is not support in plan
		// case *tree.TableOptionEngine, *tree.TableOptionSecondaryEngine, *tree.TableOptionCharset,
		// 	*tree.TableOptionCollate, *tree.TableOptionAutoIncrement, *tree.TableOptionComment,
		// 	*tree.TableOptionAvgRowLength, *tree.TableOptionChecksum, *tree.TableOptionCompression,
		// 	*tree.TableOptionConnection, *tree.TableOptionPassword, *tree.TableOptionKeyBlockSize,
		// 	*tree.TableOptionMaxRows, *tree.TableOptionMinRows, *tree.TableOptionDelayKeyWrite,
		// 	*tree.TableOptionRowFormat, *tree.TableOptionStatsPersistent, *tree.TableOptionStatsAutoRecalc,
		// 	*tree.TableOptionPackKeys, *tree.TableOptionTablespace, *tree.TableOptionDataDirectory,
		// 	*tree.TableOptionIndexDirectory, *tree.TableOptionStorageMedia, *tree.TableOptionStatsSamplePages,
		// 	*tree.TableOptionUnion, *tree.TableOptionEncryption:
		// 	return nil, moerr.NewNotSupported("statement: '%v'", tree.String(stmt, dialect.MYSQL))
		case *tree.TableOptionAUTOEXTEND_SIZE, *tree.TableOptionAvgRowLength,
			*tree.TableOptionCharset, *tree.TableOptionChecksum, *tree.TableOptionCollate, *tree.TableOptionCompression,
			*tree.TableOptionConnection, *tree.TableOptionDataDirectory, *tree.TableOptionIndexDirectory,
			*tree.TableOptionDelayKeyWrite, *tree.TableOptionEncryption, *tree.TableOptionEngine, *tree.TableOptionEngineAttr,
			*tree.TableOptionKeyBlockSize, *tree.TableOptionMaxRows, *tree.TableOptionMinRows, *tree.TableOptionPackKeys,
			*tree.TableOptionPassword, *tree.TableOptionRowFormat, *tree.TableOptionStartTrans, *tree.TableOptionSecondaryEngineAttr,
			*tree.TableOptionStatsAutoRecalc, *tree.TableOptionStatsPersistent, *tree.TableOptionStatsSamplePages,
			*tree.TableOptionTablespace, *tree.TableOptionUnion:

		default:
			return nil, moerr.NewNotSupportedf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
		}
	}

	// After handleTableOptions, so begin the partitions processing depend on TableDef
	if stmt.IcebergParam != nil {
		if err := ensureIcebergTableSurfaceEnabled(ctx.GetContext(), "CREATE EXTERNAL TABLE ENGINE=ICEBERG"); err != nil {
			return nil, err
		}
		spec, err := sqliceberg.ParseTableMappingSpec(ctx.GetContext(), stmt.IcebergParam)
		if err != nil {
			return nil, err
		}
		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: catalog.SystemExternalRel,
			},
			{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: sqliceberg.BuildCreateSQLEnvelope(spec.Mapping, spec.CatalogName),
			},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})
	} else if stmt.MongoDBParam != nil {
		if err := ensureMongoDBTableSurfaceEnabled(ctx.GetContext()); err != nil {
			return nil, err
		}
		spec, err := sqlmongodb.ParseTableMappingSpec(ctx.GetContext(), stmt.MongoDBParam, stmt.Defs, createTable.TableDef)
		if err != nil {
			return nil, err
		}
		// FeatureFlag is durable, planner-owned catalog metadata. Unlike the
		// user-controlled rel_createsql payload of a generic external table, it
		// is a typed discriminator that cannot be injected through filepath JSON.
		createTable.TableDef.FeatureFlag |= features.MongoDBExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: sqlmongodb.BuildCreateSQLEnvelope(spec.Mapping)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.DataStreamParam != nil {
		cfg, err := sqldatastream.ParseTableOptions(ctx.GetContext(), stmt.DataStreamParam)
		if err != nil {
			return nil, err
		}
		// Like MongoDB, the durable typed feature bit is the discriminator that
		// cannot be injected through the user-controlled rel_createsql JSON of a
		// generic external table.
		createTable.TableDef.FeatureFlag |= features.DataStreamExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: sqldatastream.BuildCreateSQLEnvelope(cfg)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.ForeignParam != nil {
		cfg, err := foreignext.ParseTableOptions(ctx.GetContext(), stmt.ForeignParam)
		if err != nil {
			return nil, err
		}
		// Validate the JSON shape of an inline config without dialing (the
		// session-variable fallback is resolved at scan time, so there is
		// nothing to validate here for it).
		if cfg.ConfigJSON != "" {
			if err := foreigntvf.ValidateConfig(ctx.GetContext(), foreigntvf.Kind(cfg.Kind), cfg.ConfigJSON); err != nil {
				return nil, err
			}
		}
		// Like MongoDB/datastream, the durable typed feature bit is the
		// discriminator that cannot be injected through the user-controlled
		// rel_createsql JSON of a generic external table.
		createTable.TableDef.FeatureFlag |= features.ForeignExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: foreignext.BuildCreateSQLEnvelope(cfg)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.KafkaParam != nil {
		cfg, err := sqlkafka.ParseTableOptions(ctx.GetContext(), stmt.KafkaParam)
		if err != nil {
			return nil, err
		}
		// The consumer group carries the committed-offset exactly-once
		// bookmark; default it per table so it is stable across sessions and
		// persisted concretely in the envelope.
		if cfg.Group == "" {
			cfg.Group = sqlkafka.DefaultGroup(createTable.Database, createTable.TableDef.Name)
		}
		// Like MongoDB/datastream/foreign, the durable typed feature bit is
		// the discriminator that cannot be injected through the
		// user-controlled rel_createsql JSON of a generic external table.
		createTable.TableDef.FeatureFlag |= features.KafkaExternal
		properties := []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemExternalRel},
			{Key: catalog.SystemRelAttr_CreateSQL, Value: sqlkafka.BuildCreateSQLEnvelope(cfg)},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{Properties: properties},
			},
		})
	} else if stmt.Param != nil {
		if err := ValidateExternalMCAPOptions(ctx.GetContext(), stmt.Param); err != nil {
			return nil, err
		}
		if stmt.Param.HasMCAPOptions() {
			stmt.Param.Format = tree.MCAP
			for _, col := range createTable.TableDef.Cols {
				if col.Hidden {
					continue
				}
				if err := ValidateMCAPColumn(ctx.GetContext(), strings.ToLower(col.Name), col.Typ); err != nil {
					return nil, err
				}
			}
		}
		for i := 0; i < len(stmt.Param.Option); i += 2 {
			switch strings.ToLower(stmt.Param.Option[i]) {
			case "endpoint", "region", "access_key_id", "secret_access_key", "bucket", "filepath", "compression", "format", "jsondata", "provider", "role_arn", "external_id", "hive_partitioning", "hive_partition_columns", "arrow_container", "topic", JSONBinaryOptionKey, ExternalWriteFilePatternKey, CSVCommentKey:
			default:
				return nil, moerr.NewBadConfigf(ctx.GetContext(), "the keyword '%s' is not support", strings.ToLower(stmt.Param.Option[i]))
			}
		}
		if strings.EqualFold(getRawOption(stmt.Param.Option, "format"), tree.ARROW) ||
			strings.EqualFold(stmt.Param.Format, tree.ARROW) {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "Arrow format is supported only by LOAD DATA")
		}

		if err := initJSONBinaryOption(stmt.Param); err != nil {
			return nil, err
		}
		if err := validateWriteFilePattern(ctx.GetContext(), stmt.Param, createTable.TableDef); err != nil {
			return nil, err
		}

		if err := validateAndSetHivePartitionOptions(ctx.GetContext(), ctx.GetProcess(), stmt, createTable); err != nil {
			return nil, err
		}

		if err := InitNullMap(stmt.Param, ctx); err != nil {
			return nil, err
		}
		if stmt.Param.HiveTable != nil {
			createTable.TableDef.FeatureFlag |= features.HiveExternal
			for _, key := range stmt.Param.HivePartitionCols {
				col := findColInTableDefCaseInsensitive(createTable.TableDef.Cols, key)
				if col == nil {
					return nil, moerr.NewInvalidInputf(ctx.GetContext(), "missing Hive partition column %q", key)
				}
				stmt.Param.HivePartitionColTypes = append(stmt.Param.HivePartitionColTypes, tree.HivePartColType{Id: col.Typ.Id, Width: col.Typ.Width, Scale: col.Typ.Scale, Charset: col.Typ.Charset, NullAbility: true})
			}
			// Older coordinators must reject this unrecognized S3 option at bind time.
			stmt.Param.Option = []string{"hive_catalog_version", "1"}
		}
		json_byte, err := marshalExternalTableParam(stmt.Param)
		if err != nil {
			return nil, err
		}
		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: catalog.SystemExternalRel,
			},
			{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: string(json_byte),
			},
		}
		createTable.TableDef.TableType = catalog.SystemExternalRel
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})
	} else {
		kind := catalog.SystemOrdinaryRel
		if stmt.IsClusterTable {
			kind = catalog.SystemClusterRel
		}
		// when create hidden talbe(like: auto_incr_table, index_table)， we set relKind to empty
		if catalog.IsHiddenTable(createTable.TableDef.Name) {
			kind = ""
		}
		// ALTER TABLE ... COPY rebuilds the table from regenerated DDL, which cannot carry
		// relkind. The replica must keep the original's kind rather than the one derived
		// above from its (temporary) name, or a table whose kind is the only thing hiding it
		// -- an index metadata table, a fulltext store -- becomes visible to every
		// relkind-keyed filter after any ALTER. The caller supplies it via
		// StatementOption.WithKeepRelKind; "" is a legitimate value, hence the presence flag.
		if v := ctx.GetContext().Value(defines.RelKindKey{}); v != nil {
			if keep, ok := v.(string); ok {
				kind = keep
			}
		}
		createSQL := createTableSQLForCatalog(ctx, stmt)
		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: kind,
			},
			{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: createSQL,
			},
		}
		createTable.TableDef.Defs = append(createTable.TableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})
	}

	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	bindContext := NewBindContext(builder, nil)

	// set partition(unsupport now)
	if stmt.PartitionOption != nil {
		// Foreign keys are not yet supported in conjunction with partitioning
		// see: https://dev.mysql.com/doc/relnotes/mysql/8.0/en/news-8-0-14.html
		//
		// Fkeys covers references bound at plan time (including self
		// references), UnresolvedFkParents covers forward references admitted
		// under foreign_key_checks=0 while the parent table is still absent,
		// and FksReferToMe covers deferred references registered by previously
		// created children that would bind to this table once it exists. No
		// foreign key may involve a partitioned relation in either direction.
		if len(createTable.TableDef.Fkeys) > 0 ||
			len(createTable.UnresolvedFkParents) > 0 ||
			len(createTable.FksReferToMe) > 0 {
			return nil, moerr.NewErrForeignKeyOnPartitioned(ctx.GetContext())
		}

		nodeID := builder.appendNode(&plan.Node{
			NodeType:    plan.Node_TABLE_SCAN,
			Stats:       nil,
			ObjRef:      nil,
			TableDef:    createTable.TableDef,
			BindingTags: []int32{builder.genNewBindTag()},
		}, bindContext)

		err = builder.addBinding(nodeID, tree.AliasClause{}, bindContext, createTable.Database)
		if err != nil {
			return nil, err
		}

		partitionBinder := NewPartitionBinder(builder, bindContext)
		// LIKE, CLONE, TRUNCATE and a copying ALTER replay the table's stored
		// definition, which may call a user-defined function created before
		// new definitions refused them.
		partitionBinder.stored = ddlReplayForTable(ctx.GetContext(), createTable.TableDef.Name) != nil
		createTable.TableDef.Partition, err = partitionBinder.buildPartitionDefs(ctx.GetContext(), stmt.PartitionOption)
		if err != nil {
			return nil, err
		}
	}

	if stmt.Temporary {
		catalog.MarkTableDefTemporary(createTable.TableDef)
	}
	if !isPrepareStmt {
		asSelectQuery = nil
	}
	if err := validatePersistedTableIdentifiers(ctx.GetContext(), createTable.TableDef); err != nil {
		return nil, err
	}
	if !stmt.IsAsSelect {
		if err := validateUniquePersistedTableColumns(ctx.GetContext(), createTable.TableDef); err != nil {
			return nil, err
		}
	}
	// The archive loader independently verifies the reconstructed definition
	// against the archive fingerprint before publishing the new relation.
	if _, archiveReplay := TableDumpSchemaReplay(ctx.GetContext()); !archiveReplay {
		var allowedAutoIncrementTails map[string]struct{}
		if replay := ddlReplayForTable(ctx.GetContext(), tableName); replay != nil && replay.target.IsTemporary == stmt.Temporary {
			allowedAutoIncrementTails = replay.allowedAutoIncrementTails
		}
		allowedAutoIncrementTails = allowLegacyCatalogAutoIncrement(ctx, createTable.Database, tableName, allowedAutoIncrementTails)
		if err := validateAutoIncrementKeys(ctx.GetContext(), createTable.TableDef, allowedAutoIncrementTails); err != nil {
			return nil, err
		}
	}

	if state, ok := mvdefinition.GetStateCreation(ctx.GetContext(), createTable.Database, createTable.TableDef.Name); ok {
		target := createTable.TableDef
		target.TableType = catalog.SystemViewRel
		target.ViewSql = &plan.ViewDef{View: state.ViewSQL}
		for _, item := range target.Defs {
			if props := item.GetProperties(); props != nil {
				for _, p := range props.Properties {
					if p.Key == catalog.SystemRelAttr_Kind {
						p.Value = catalog.SystemViewRel
					}
				}
			}
		}
		target.Defs = append(target.Defs, &plan.TableDef_DefType{Def: &plan.TableDef_DefType_Properties{Properties: &plan.PropertiesDef{Properties: []*plan.Property{{Key: mvdefinition.OwnerProperty, Value: mvdefinition.EncodeOwner(state.Owner)}}}}})
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_TABLE,
				Query:   asSelectQuery,
				Definition: &plan.DataDefinition_CreateTable{
					CreateTable: createTable,
				},
			},
		},
	}, nil
}

func validateIdentifierEncoding(ctx context.Context, name string) error {
	if !utf8.ValidString(name) {
		return moerr.NewInvalidInputf(ctx, "identifier %q is not valid UTF-8", name)
	}
	return nil
}

func validateIdentifier(ctx context.Context, name string) error {
	if err := validateIdentifierEncoding(ctx, name); err != nil {
		return err
	}
	if getNumOfCharacters(name) <= MaxIdentifierLength {
		return nil
	}

	return moerr.NewTooLongIdent(ctx, name)
}

func validateCreateTableIdentifier(ctx CompilerContext, name string) error {
	err := validateIdentifier(ctx.GetContext(), name)
	if err == nil {
		return nil
	}

	// Internal DDL and session-scoped temporary tables can materialize generated
	// physical names with UUID prefixes or suffixes.
	if moerr.IsMoErrCode(err, moerr.ErrTooLongIdent) &&
		(defines.IsInternalExecutor(ctx.GetContext()) || isGeneratedSessionTempTableName(ctx, name)) {
		return nil
	}

	return err
}

func validateTableDefinitionIdentifiers(ctx context.Context, defs tree.TableDefs) error {
	for _, def := range defs {
		if err := validateTableDefinitionIdentifier(ctx, def); err != nil {
			return err
		}
	}
	return nil
}

func validateTableDefinitionIdentifier(ctx context.Context, def tree.TableDef) error {
	validateNames := func(names ...string) error {
		for _, name := range names {
			if err := validateIdentifier(ctx, name); err != nil {
				return err
			}
		}
		return nil
	}

	switch def := def.(type) {
	case *tree.ColumnTableDef:
		if err := validateNames(def.Name.ColNameOrigin()); err != nil {
			return err
		}
		for _, attr := range def.Attributes {
			if check, ok := attr.(*tree.AttributeCheckConstraint); ok {
				if err := validateNames(check.Name); err != nil {
					return err
				}
			}
		}
	case *tree.PrimaryKeyIndex:
		return validateNames(def.Name, def.ConstraintSymbol)
	case *tree.Index:
		return validateNames(def.Name)
	case *tree.UniqueIndex:
		return validateNames(def.Name, def.ConstraintSymbol)
	case *tree.ForeignKey:
		return validateNames(def.Name, def.ConstraintSymbol)
	case *tree.FullTextIndex:
		return validateNames(def.Name)
	case *tree.CheckIndex:
		return validateNames(def.ConstraintSymbol)
	}
	return nil
}

func validatePersistedTableIdentifiers(ctx context.Context, tableDef *plan.TableDef) error {
	if tableDef == nil {
		return nil
	}
	for _, col := range tableDef.Cols {
		if col == nil || col.Hidden {
			continue
		}
		name := col.OriginName
		if name == "" {
			name = col.Name
		}
		if err := validateIdentifier(ctx, name); err != nil {
			return err
		}
	}
	for _, index := range tableDef.Indexes {
		if index != nil {
			if err := validateIdentifier(ctx, index.IndexName); err != nil {
				return err
			}
		}
	}
	for _, foreignKey := range tableDef.Fkeys {
		if foreignKey != nil {
			if err := validateIdentifier(ctx, foreignKey.Name); err != nil {
				return err
			}
		}
	}
	for _, check := range tableDef.Checks {
		if check != nil {
			if err := validateIdentifier(ctx, check.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

// Explicit and SELECT-inferred columns share the target table's namespace.
func validateCreateColumnName(ctx context.Context, name, original string) error {
	if catalog.IsReservedExternalColName(name) {
		return moerr.NewInvalidInputf(ctx, "column name %s is reserved for external table scans", original)
	}
	if !checkTableColumnNameValid(name) {
		return moerr.NewInvalidInputf(ctx, "table column name '%s' is illegal and conflicts with internal keyword", original)
	}
	return nil
}

func validateUniquePersistedTableColumns(ctx context.Context, tableDef *plan.TableDef) error {
	if tableDef == nil {
		return nil
	}

	// Column lookup is case-insensitive even when lower_case_table_names is 0.
	columnNames := make(map[string]struct{}, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col == nil || col.Hidden {
			continue
		}
		name := col.GetOriginCaseName()
		compareName := col.Name
		if compareName == "" {
			compareName = name
		}
		key := commonutil.EqualFoldKey(compareName)
		if _, exists := columnNames[key]; exists {
			return moerr.NewErrDupFieldName(ctx, name)
		}
		columnNames[key] = struct{}{}
	}
	return nil
}

func isGeneratedSessionTempTableName(ctx CompilerContext, name string) bool {
	rootStmt, err := parsers.ParseOne(
		ctx.GetContext(),
		dialect.MYSQL,
		ctx.GetRootSql(),
		ctx.GetLowerCaseTableNames(),
	)
	if err != nil {
		return false
	}
	defer rootStmt.Free()
	if _, isCreateTable := rootStmt.(*tree.CreateTable); isCreateTable {
		return false
	}

	proc := ctx.GetProcess()
	if proc == nil || proc.GetSessionInfo() == nil {
		return false
	}
	sessionID := strings.ReplaceAll(proc.GetSessionInfo().SessionId.String(), "-", "")
	return strings.HasPrefix(name, defines.TempTableNamePrefix+sessionID+"_")
}

func normalizeLegacyTextCollationForCreateLike(tableDef *plan.TableDef) *plan.TableDef {
	legacy := tableDef.DefaultCharset == uint32(types.CharsetLegacy)
	if !legacy {
		for _, col := range tableDef.Cols {
			if isCharacterColumnType(col.Typ) && col.Typ.Charset == uint32(types.CharsetLegacy) {
				legacy = true
			}
		}
	}
	if !legacy {
		return tableDef
	}

	// Charset zero was persisted before the field had semantics. CREATE LIKE
	// reparses a generated DDL skeleton, so spell legacy text as utf8mb4_bin to
	// retain its historical bytewise ordering. SHOW CREATE uses the same public
	// compatibility spelling for catalog rows that still contain legacy text.
	clone := DeepCopyTableDef(tableDef, true)
	if clone.DefaultCharset == uint32(types.CharsetLegacy) {
		clone.DefaultCharset = uint32(types.CharsetUTF8MB4Bin)
	}
	clone.EnumUnsupportedDefault = nil
	for _, col := range clone.Cols {
		switch types.T(col.Typ.Id) {
		case types.T_char, types.T_varchar, types.T_text:
			if col.Typ.Charset == uint32(types.CharsetLegacy) {
				col.Typ.Charset = uint32(types.CharsetUTF8MB4Bin)
			}
		}
	}
	return clone
}

func makeClusterTableAttributeDefault(colType plan.Type) *plan.Default {
	return &plan.Default{
		Expr: plan.NewLiteralExpr(plan.Type{Id: colType.Id, NotNullable: true}, &Const{
			Value: &plan.Literal_U32Val{U32Val: catalog.System_Account},
		}),
		NullAbility: false,
	}
}

func isNativeUnicodeStringType(typ Type) bool {
	return types.T(typ.Id).IsMySQLString() &&
		types.IsUnicodeCollation(uint8(typ.Charset)) &&
		typ.CollationVersion == uint32(collation.RevisionV1)
}

func hasNativeUnicodeUniqueIndex(indexInfos []*tree.UniqueIndex, colMap map[string]*ColDef) bool {
	for _, indexInfo := range indexInfos {
		if indexInfo == nil {
			continue
		}
		for _, keyPart := range indexInfo.KeyParts {
			if keyPart == nil || keyPart.ColName == nil {
				continue
			}
			if col, ok := colMap[keyPart.ColName.ColName()]; ok && isNativeUnicodeStringType(col.Typ) {
				return true
			}
		}
	}
	return false
}

// userColumnCount excludes MO-owned columns, including the cluster-table
// account column, while counting user-defined generated columns normally.
func userColumnCount(cols []*ColDef, clusterTable bool) int {
	count := 0
	for _, col := range cols {
		if !col.Hidden && !(clusterTable && col.Name == util.GetClusterTableAttributeName()) {
			count++
		}
	}
	return count
}

func validateAlterColumnCount(ctx context.Context, original, target *TableDef) error {
	limit := max(TableColumnCountLimit, userColumnCount(original.Cols, util.TableIsClusterTable(original.TableType)))
	if userColumnCount(target.Cols, util.TableIsClusterTable(target.TableType)) > limit {
		return moerr.NewErrTooManyFields(ctx)
	}
	return nil
}

// createsExternalTable reports whether stmt creates an external table, whose
// data another system or a file holds.
func createsExternalTable(stmt *tree.CreateTable) bool {
	return stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil ||
		stmt.DataStreamParam != nil || stmt.ForeignParam != nil || stmt.KafkaParam != nil
}

// PRIMARY KEY implies NOT NULL for each part, including columns without
// an explicit NOT NULL attribute. DEFAULT(col) reads the Default metadata.
func markPrimaryKeyNotNull(col *ColDef) {
	col.NotNull = true
	col.Default.NullAbility = false
}

func buildTableDefs(stmt *tree.CreateTable, ctx CompilerContext, createTable *plan.CreateTable, asSelectCols []*ColDef, isPrepareStmt bool) error {
	columnLimit := TableColumnCountLimit
	columnLimit = max(columnLimit, defines.AlterCopyColumnLimit(ctx.GetContext(), createTable.Database, string(stmt.Table.ObjectName)))
	if userColumnCount(asSelectCols, stmt.IsClusterTable) > columnLimit {
		return moerr.NewErrTooManyFields(ctx.GetContext())
	}

	// Observe the name-lock generation before reading FK catalog facts. A
	// cache miss remains unknown and forces execution to refresh before effects.
	if proc := ctx.GetProcess(); proc != nil && !createTable.Temporary && !IsFkBannedDatabase(createTable.Database) {
		if txn := proc.GetTxnOperator(); txn != nil && txn.Txn().IsPessimistic() && txn.Txn().IsRCIsolation() {
			if service := proc.GetLockService(); service != nil {
				actor, err := ctx.GetAccountId()
				if err != nil {
					return err
				}
				binding, err := service.GetLockTableBind(actor, catalog.MO_TABLES_ID)
				if err != nil {
					return err
				}
				createTable.FkNameBinding = &binding
			}
		}
	}
	// the context in which this statement's column declarations are typed
	remapCtx := withRuneRemap(ctx, createTable.Database, createsExternalTable(stmt))
	replay := ddlReplayForTable(ctx.GetContext(), string(stmt.Table.ObjectName))
	// all below fields' key is lower case
	// Keep the SELECT output schema in its original coordinate system. The
	// explicit column pass may replace matching entries in asSelectCols, but
	// inherited source defaults were bound before that replacement.
	sourceColumnDefs := append([]*ColDef(nil), asSelectCols...)
	var primaryKeys []string
	colMap := make(map[string]*ColDef)
	defaultMap := make(map[string]string)
	uniqueIndexInfos := make([]*tree.UniqueIndex, 0)
	fullTextIndexInfos := make([]*tree.FullTextIndex, 0)
	secondaryIndexInfos := make([]*tree.Index, 0)
	fkDatasOfFKSelfRefer := make([]*FkData, 0)
	type declaredFk struct {
		def  *plan.ForeignKeyDef
		cols []string
	}
	var allDeclaredFks []declaredFk
	dedupFkName := make(UnorderedSet[string])
	type pendingCheckDef struct {
		name       string
		expr       tree.Expr
		columnName string
		enforced   bool
	}
	pendingChecks := make([]pendingCheckDef, 0)
	defaults, err := tableDatabaseDefaults(ctx, createTable.Database, stmt.Options)
	if err != nil {
		return err
	}
	createTable.DatabaseDefaults = defaults
	var tableCharset uint32
	if defaults != nil && defaults.Version != 0 {
		// Inheritance carries the resolved identity and must not consult an
		// unrelated (possibly unsupported) server default first.
		tableCharset = defaults.CollationId
	} else {
		tableCharset, err = tableDefaultCharset(ctx, stmt.Options)
		if err != nil {
			return err
		}
	}
	createTable.TableDef.DefaultCharset = tableCharset
	if types.IsUnicodeCollation(uint8(tableCharset)) {
		createTable.TableDef.CollationVersion = uint32(types.CollationVersionV1)
	} else {
		createTable.TableDef.CollationVersion = uint32(types.CollationVersionLegacy)
	}

	if createsExternalTable(stmt) {
		if err := rejectExternalTableInlineIndexes(ctx.GetContext(), stmt); err != nil {
			return err
		}
	}
	if stmt.MongoDBParam != nil {
		if err := rejectMongoDBExternalTableOnUpdate(ctx.GetContext(), stmt); err != nil {
			return err
		}
	}

	// Pre-scan all column definitions so that generated columns can reference
	// base columns defined later in the CREATE TABLE statement (forward reference).
	var allColDefs []*ColDef
	var isGeneratedCol []bool
	explicitColumnCount := 0
	for _, item := range stmt.Defs {
		if def, ok := item.(*tree.ColumnTableDef); ok {
			if !stmt.IsClusterTable || def.Name.ColName() != util.GetClusterTableAttributeName() {
				explicitColumnCount++
				if explicitColumnCount > columnLimit {
					return moerr.NewErrTooManyFields(ctx.GetContext())
				}
			}
			cType, err := getColumnTypeFromAst(remapCtx, def, tableCharset, replay)
			if err != nil {
				return err
			}
			isGen := false
			for _, attr := range def.Attributes {
				switch attr.(type) {
				case *tree.AttributeGeneratedAlways:
					isGen = true
				case *tree.AttributeAutoIncrement:
					cType.AutoIncr = true
				}
			}
			allColDefs = append(allColDefs, &ColDef{Name: def.Name.ColName(), Typ: cType})
			isGeneratedCol = append(isGeneratedCol, isGen)
		}
	}

	// a copied expression stays bound to the source's column types
	typeChanges := replay.typeChanges(allColDefs)

	type pendingGenColDef struct {
		idx           int
		def           *tree.ColumnTableDef
		colType       plan.Type
		colName       string
		colNameOrigin string
		preserved     *replayedColumnExpressions
		changedResult *plan.Type
	}
	var pendingGenCols []pendingGenColDef

	genColIdx := 0 // tracks the current column's position in allColDefs
	// The legacy implicit-TIMESTAMP exception belongs to the first TIMESTAMP
	// definition, even when that column has an explicit NULL, DEFAULT, or
	// ON UPDATE clause. Do not consume the exception only after synthesis.
	legacyTimestampFirstSeen := false
	legacyTimestampDefaults := legacyImplicitTimestampDefaults(ctx)
	for _, item := range stmt.Defs {
		switch def := item.(type) {
		case *tree.ColumnTableDef:
			colType, err := getColumnTypeFromAst(remapCtx, def, tableCharset, replay)
			if err != nil {
				return err
			}
			firstLegacyTimestamp := types.T(colType.Id) == types.T_timestamp && !legacyTimestampFirstSeen
			if firstLegacyTimestamp {
				legacyTimestampFirstSeen = true
			}
			if colType.Id == int32(types.T_char) || colType.Id == int32(types.T_varchar) ||
				colType.Id == int32(types.T_binary) || colType.Id == int32(types.T_varbinary) {
				if colType.GetWidth() > types.MaxStringSize {
					return moerr.NewInvalidInputf(ctx.GetContext(), "string width (%d) is too long", colType.GetWidth())
				}
			}
			if colType.Id == int32(types.T_array_float32) || colType.Id == int32(types.T_array_float64) {
				if colType.GetWidth() > types.MaxArrayDimension {
					return moerr.NewInvalidInputf(ctx.GetContext(), "vector width (%d) is too long", colType.GetWidth())
				}
			}
			if colType.Id == int32(types.T_bit) {
				if colType.Width == 0 {
					colType.Width = 1
				}
				if colType.Width > types.MaxBitLen {
					return moerr.NewInvalidInputf(ctx.GetContext(), "bit width (%d) is too long (max = %d) ", colType.GetWidth(), types.MaxBitLen)
				}
			}
			var pks []string
			var comment string
			var auto_incr bool
			var isGenerated bool
			colName := def.Name.ColName()
			// only used in error message and ColDef.OriginName
			colNameOrigin := def.Name.ColNameOrigin()
			if err := validateCreateColumnName(ctx.GetContext(), colName, colNameOrigin); err != nil {
				return err
			}
			for _, attr := range def.Attributes {
				switch attribute := attr.(type) {
				case *tree.AttributeCheckConstraint:
					if err := rejectWindowFunction(ctx, attribute.Expr); err != nil {
						return err
					}
				case *tree.AttributeGeneratedAlways:
					isGenerated = true
				case *tree.AttributePrimaryKey, *tree.AttributeKey:
					if err := rejectNativeUnicodePrimaryKey(ctx.GetContext(), colType, colNameOrigin); err != nil {
						return err
					}
					if colType.GetId() == int32(types.T_blob) {
						return moerr.NewNotSupported(ctx.GetContext(), "blob type in primary key")
					}
					if colType.GetId() == int32(types.T_text) {
						return moerr.NewNotSupported(ctx.GetContext(), "text type in primary key")
					}
					if colType.GetId() == int32(types.T_datalink) {
						return moerr.NewNotSupported(ctx.GetContext(), "datalink type in primary key")
					}
					if colType.GetId() == int32(types.T_json) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("JSON column '%s' cannot be in primary key", colNameOrigin))
					}
					if types.T(colType.GetId()).IsArray() {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("VECTOR column '%s' cannot be in primary key", colNameOrigin))
					}
					if err := lowPrecisionKeyError(ctx.GetContext(), colType.GetId(), colNameOrigin, "primary"); err != nil {
						return err
					}
					if isSetPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("SET column '%s' cannot be in primary key", colNameOrigin))

					}
					if isGeometryPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("GEOMETRY column '%s' cannot be in primary key", colNameOrigin))
					}
					pks = append(pks, colName)
				case *tree.AttributeComment:
					comment = attribute.CMT.String()
					if getNumOfCharacters(comment) > maxLengthOfColumnComment {
						return moerr.NewInvalidInputf(ctx.GetContext(), "comment for column '%s' is too long", colNameOrigin)
					}
				case *tree.AttributeAutoIncrement:
					auto_incr = true
					if !types.T(colType.GetId()).IsInteger() {
						return moerr.NewNotSupported(ctx.GetContext(), "the auto_incr column is only support integer type now")
					}
				case *tree.AttributeUnique, *tree.AttributeUniqueKey:
					if isSetPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("SET column '%s' cannot be in unique index", colNameOrigin))

					}
					if isGeometryPlanType(&colType) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("GEOMETRY column '%s' cannot be in unique index", colNameOrigin))
					}
					if err := lowPrecisionKeyError(ctx.GetContext(), colType.GetId(), colNameOrigin, "unique"); err != nil {
						return err
					}
					uniqueIndexInfos = append(uniqueIndexInfos, &tree.UniqueIndex{
						KeyParts: []*tree.KeyPart{{ColName: def.Name}},
						Name:     colName,
					})
				}
			}
			if len(pks) > 0 {
				if len(primaryKeys) > 0 {
					return moerr.NewErrMultiplePriKey(ctx.GetContext())
				}
				primaryKeys = pks
			}

			var defaultValue *plan.Default
			var onUpdateExpr *plan.OnUpdate
			var generatedCol *plan.GeneratedCol
			var preserved *replayedColumnExpressions
			var changedResult *plan.Type
			if replay != nil {
				preserved = replay.columns[strings.ToLower(colName)]
				if change, ok := typeChanges[int32(genColIdx)]; ok && change.stored.Id == colType.Id {
					changedResult = &colType
				}
			}

			if isGenerated {
				var isStored bool
				for _, attr := range def.Attributes {
					if ga, ok := attr.(*tree.AttributeGeneratedAlways); ok {
						isStored = ga.Stored
						break
					}
				}
				// Placeholder keeps GeneratedCol != nil and IsStored accurate while
				// deferring expression binding until every non-generated column's
				// Default has been populated in allColDefs (for forward DEFAULT(col)).
				generatedCol = &plan.GeneratedCol{IsStored: isStored}
				pendingGenCols = append(pendingGenCols, pendingGenColDef{
					idx:           genColIdx,
					def:           def,
					colType:       colType,
					colName:       colName,
					colNameOrigin: colNameOrigin,
					preserved:     preserved,
					changedResult: changedResult,
				})
				// Generated columns preserve declared nullability but use no default expr for storage layer compatibility
				defaultValue = &plan.Default{
					NullAbility:  getColumnNullAbility(def),
					Expr:         nil,
					OriginString: "",
				}
			} else {
				if preserved != nil && preserved.defaultExpr != nil {
					defaultValue = proto.Clone(preserved.defaultExpr).(*plan.Default)
					if defaultValue.Expr, err = adaptReplayedExpr(ctx.GetContext(), defaultValue.Expr, typeChanges, changedResult); err != nil {
						return err
					}
				} else {
					if replay != nil && replay.target != nil &&
						retainedDefaultBinary(FindColumn(replay.target.Cols, colName)) {
						return retainedDefaultBinaryReplayError(ctx.GetContext(), colNameOrigin)
					}
					explicitOnUpdate := false
					for _, attr := range def.Attributes {
						if _, ok := attr.(*tree.AttributeOnUpdate); ok {
							explicitOnUpdate = true
							break
						}
					}
					legacyImplicit := firstLegacyTimestamp &&
						!hasExplicitNullableAttribute(def) &&
						!hasExplicitDefaultAttribute(def) &&
						!explicitOnUpdate &&
						legacyTimestampDefaults
					if legacyImplicit {
						defaultValue, err = buildImplicitCurrentTimestampDefault(colType, ctx.GetProcess())
						if err != nil {
							return err
						}
						implicitExpr, implicitErr := buildImplicitCurrentTimestampExpr(colType, ctx.GetProcess())
						if implicitErr != nil {
							return implicitErr
						}
						onUpdateExpr = &plan.OnUpdate{Expr: implicitExpr, OriginString: "CURRENT_TIMESTAMP()"}
					} else {
						defaultDef := def
						if colType.Id == int32(types.T_timestamp) && legacyTimestampDefaults && !hasExplicitNullableAttribute(def) {
							// Nullability applies to every legacy TIMESTAMP, independently
							// of first-column automation. Do not mutate the parser's AST.
							copy := *def
							copy.Attributes = append([]tree.ColumnAttribute(nil), def.Attributes...)
							if getColumnNullAbility(def) {
								copy.Attributes = append(copy.Attributes, &tree.AttributeNull{Is: false})
							}
							if !hasExplicitDefaultAttribute(def) {
								copy.Attributes = append(copy.Attributes, &tree.AttributeDefault{
									Expr: tree.NewNumVal("0000-00-00 00:00:00", "0000-00-00 00:00:00", false, tree.P_char),
								})
							}
							defaultDef = &copy
						}
						defaultValue, err = buildDefaultExprWithColumns(ddlExpressionContext(ctx, ctx.GetContext()), defaultDef, colType, ctx.GetProcess(), allColDefs, crc32CopyColumn(replay, colName))
					}
				}
				if err != nil && isEnumPlanType(&colType) && moerr.IsMoErrCode(err, moerr.ErrInvalidDefault) {
					deferDefault := stmt.IfNotExists || isPrepareStmt
					// A preceding duplicate has a statement diagnostic of its own.
					// Let the execution owner report it in column order.
					for i := 0; i < genColIdx && !deferDefault; i++ {
						previous := allColDefs[i]
						if !isEnumPlanType(&previous.Typ) {
							continue
						}
						members, decodeErr := types.DecodeEnumMembers(previous.Typ.Enumvalues, previous.Typ.GetEnumEncoding())
						if decodeErr != nil {
							return decodeErr
						}
						scanErr := members.WalkDuplicates(previous.Typ.EnumCollation, ctx.GetContext().Err, func(string) (bool, error) {
							deferDefault = true
							return true, nil
						})
						if scanErr != nil {
							return scanErr
						}
					}
					if deferDefault {
						// The existing-table check belongs to execution, and a prepared
						// statement can observe a different catalog at execution. This
						// placeholder is never persisted when the CREATE proceeds.
						if createTable.InvalidEnumDefaultColumn == "" {
							createTable.InvalidEnumDefaultColumn = colNameOrigin
						}
						placeholder := makePlan2NullConstExprWithType()
						placeholder.Typ = colType
						defaultValue = &plan.Default{NullAbility: getColumnNullAbility(def), Expr: placeholder, OriginString: "NULL"}
						err = nil
					}
				}
				if err != nil {
					return err
				}
				if auto_incr && defaultValue.Expr != nil {
					return moerr.NewInvalidInputf(ctx.GetContext(), "invalid default value for '%s'", colNameOrigin)
				}

				if preserved != nil && preserved.onUpdate != nil {
					onUpdateExpr = proto.Clone(preserved.onUpdate).(*plan.OnUpdate)
					if onUpdateExpr.Expr, err = adaptReplayedExpr(ctx.GetContext(), onUpdateExpr.Expr, typeChanges, changedResult); err != nil {
						return err
					}
				} else {
					explicitOnUpdate, updateErr := buildOnUpdate(ddlExpressionContext(ctx, ctx.GetProcess().Ctx), def, colType, ctx.GetProcess())
					if updateErr != nil {
						return updateErr
					}
					if explicitOnUpdate != nil {
						onUpdateExpr = explicitOnUpdate
					}
				}
			}

			colType.AutoIncr = auto_incr
			col := &ColDef{
				Name:         colName,
				OriginName:   colNameOrigin,
				Alg:          plan.CompressType_Lz4,
				Typ:          colType,
				Default:      defaultValue,
				OnUpdate:     onUpdateExpr,
				Comment:      comment,
				GeneratedCol: generatedCol,
			}
			// Keep the pre-scanned schema in lockstep with the finalized column.
			// Later generated/default expressions use it as their row scope, and
			// the final dependency validation uses the persisted metadata.
			allColDefs[genColIdx] = col
			// if same name col in asSelectCols, overwrite it; add into colMap && createTable.TableDef.Cols later
			if idx := slices.IndexFunc(asSelectCols, func(c *ColDef) bool { return c.Name == col.Name }); idx != -1 {
				asSelectCols[idx] = col
			} else {
				colMap[colName] = col
				createTable.TableDef.Cols = append(createTable.TableDef.Cols, col)

				// get default val from ast node
				attrIdx := slices.IndexFunc(def.Attributes, func(a tree.ColumnAttribute) bool {
					_, ok := a.(*tree.AttributeDefault)
					return ok
				})
				if attrIdx != -1 {
					defaultAttr := def.Attributes[attrIdx].(*tree.AttributeDefault)
					fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
					defaultAttr.Format(fmtCtx)
					// defaultAttr.Format start with "default ", trim first 8 chars
					defaultMap[colName] = fmtCtx.String()[8:]
				} else {
					defaultMap[colName] = "NULL"
				}
			}
			for _, attr := range def.Attributes {
				check, ok := attr.(*tree.AttributeCheckConstraint)
				if !ok {
					continue
				}
				if stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil {
					return moerr.NewNotSupported(
						ctx.GetContext(),
						"CHECK constraints on external tables",
					)
				}
				pendingChecks = append(pendingChecks, pendingCheckDef{
					name:       check.Name,
					expr:       check.Expr,
					columnName: colName,
					enforced:   check.Enforced,
				})
			}
			genColIdx++
		case *tree.PrimaryKeyIndex:
			if len(primaryKeys) > 0 {
				return moerr.NewErrMultiplePriKey(ctx.GetContext())
			}
			pksMap := map[string]bool{}
			for _, key := range def.KeyParts {
				name := key.ColName.ColName() // name of primary key column
				if _, ok := pksMap[name]; ok {
					return moerr.NewInvalidInputf(ctx.GetContext(), "duplicate column name '%s' in primary key", key.ColName.ColNameOrigin())
				}

				if col, ok := colMap[name]; ok {
					if err := checkIndexColumnSupportability(ctx.GetContext(), col, key, "primary"); err != nil {
						return err
					}
				}

				primaryKeys = append(primaryKeys, name)
				pksMap[name] = true
			}
		case *tree.Index:
			if hasFunctionalKey(def.KeyParts) {
				if stmt.Temporary || stmt.IsClusterTable || stmt.IsAsSelect || stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil {
					return moerr.NewNotSupported(ctx.GetContext(), "functional indexes require ordinary persistent tables")
				}
				secondaryIndexInfos = append(secondaryIndexInfos, def)
				continue
			}
			err := checkIndexKeypartSupportability(ctx.GetContext(), def.KeyParts)
			if err != nil {
				return err
			}
			if err = checkSpatialIndexColumnSupport(ctx, def, colMap); err != nil {
				return err
			}

			secondaryIndexInfos = append(secondaryIndexInfos, def)
			for _, key := range def.KeyParts {
				name := key.ColName.ColName()

				if col, ok := colMap[name]; ok {
					if err := checkIndexColumnSupportability(ctx.GetContext(), col, key, indexColumnCheckKind(def.KeyType)); err != nil {
						return err
					}
				}
			}
		case *tree.UniqueIndex:
			err := checkIndexKeypartSupportability(ctx.GetContext(), def.KeyParts)
			if err != nil {
				return err
			}

			uniqueIndexInfos = append(uniqueIndexInfos, def)
			for _, key := range def.KeyParts {
				name := key.ColName.ColName()

				if col, ok := colMap[name]; ok {
					keyFormat := collation.KeyFormatLegacy
					if isNativeUnicodeStringType(col.Typ) {
						keyFormat = collation.KeyFormatV1
					}
					if err := checkIndexColumnSupportabilityWithKeyFormat(ctx.GetContext(), col, key, "unique", keyFormat); err != nil {
						return err
					}
				}
			}
		case *tree.FullTextIndex:
			err := checkIndexKeypartSupportability(ctx.GetContext(), def.KeyParts)
			if err != nil {
				return err
			}

			fullTextIndexInfos = append(fullTextIndexInfos, def)
			for _, key := range def.KeyParts {
				name := key.ColName.ColName()
				if col, ok := colMap[name]; ok {
					if col.Typ.Id == int32(types.T_blob) {
						return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("BLOB column '%s' cannot be in index", key.ColName.ColNameOrigin()))
					}
				}
			}
		case *tree.ForeignKey:
			if stmt.MongoDBParam != nil {
				return moerr.NewNotSupported(
					ctx.GetContext(),
					"FOREIGN KEY constraints on MongoDB external tables",
				)
			}
			if createTable.Temporary {
				return moerr.NewNotSupported(ctx.GetContext(), "add foreign key for temporary table")
			}
			if len(asSelectCols) != 0 {
				return moerr.NewNYI(ctx.GetContext(), "add foreign key in create table ... as select statement")
			}
			if IsFkBannedDatabase(createTable.Database) {
				return moerr.NewInternalErrorf(ctx.GetContext(), "can not create foreign keys in %s", createTable.Database)
			}
			err := adjustConstraintName(ctx.GetContext(), def)
			if err != nil {
				return err
			}
			fkData, err := getForeignKeyData(ctx, createTable.Database, createTable.TableDef, def)
			if err != nil {
				return err
			}

			if def.ConstraintSymbol != fkData.Def.Name {
				return moerr.NewInternalErrorf(ctx.GetContext(), "different fk name %s %s", def.ConstraintSymbol, fkData.Def.Name)
			}

			// dedup
			if dedupFkName.Find(fkData.Def.Name) {
				return moerr.NewInternalErrorf(ctx.GetContext(), "duplicate fk name %s", fkData.Def.Name)
			}
			dedupFkName.Insert(fkData.Def.Name)

			if fkData.Cols != nil {
				allDeclaredFks = append(allDeclaredFks, declaredFk{def: fkData.Def, cols: fkData.Cols.Cols})
			}
			if fkData.ForwardRefer {
				createTable.UnresolvedFkParents = append(createTable.UnresolvedFkParents, &plan.ObjectRef{
					DbName: fkData.ParentDbName, ObjName: fkData.ParentTableName,
				})
			}
			// only setups foreign key without forward reference
			if !fkData.ForwardRefer {
				createTable.FkDbs = append(createTable.FkDbs, fkData.ParentDbName)
				createTable.FkTables = append(createTable.FkTables, fkData.ParentTableName)
				createTable.FkCols = append(createTable.FkCols, fkData.Cols)
				createTable.TableDef.Fkeys = append(createTable.TableDef.Fkeys, fkData.Def)
			}

			// save self reference foreign keys
			if fkData.IsSelfRefer {
				fkDatasOfFKSelfRefer = append(fkDatasOfFKSelfRefer, fkData)
			} else {
				createTable.UpdateFkSqls = append(createTable.UpdateFkSqls, fkData.UpdateSql)
			}
		case *tree.CheckIndex:
			if err := rejectWindowFunction(ctx, def.Expr); err != nil {
				return err
			}
			if stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil {
				return moerr.NewNotSupported(
					ctx.GetContext(),
					"CHECK constraints on external tables",
				)
			}
			pendingChecks = append(pendingChecks, pendingCheckDef{
				name:     def.ConstraintSymbol,
				expr:     def.Expr,
				enforced: def.Enforced,
			})
		default:
			return moerr.NewNYIf(ctx.GetContext(), "table def: '%v'", def)
		}
	}

	// Matching explicit CTAS definitions replace SELECT slots; only target-only
	// columns are in TableDef.Cols here. Check their union before CTAS remapping.
	if userColumnCount(createTable.TableDef.Cols, stmt.IsClusterTable)+userColumnCount(asSelectCols, stmt.IsClusterTable) > columnLimit {
		return moerr.NewErrTooManyFields(ctx.GetContext())
	}

	if err := validateDefaultColumnDependencies(ctx.GetContext(), allColDefs); err != nil {
		return err
	}

	if stmt.IsAsSelect {
		// Explicit CTAS columns can replace SELECT slots. Register them
		// before resolving key names, but remap expressions after binding.
		for _, col := range asSelectCols {
			if err := validateCreateColumnName(ctx.GetContext(), col.Name, col.GetOriginCaseName()); err != nil {
				return err
			}
			colMap[col.Name] = col
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, col)
		}
	}

	// Generated expressions can fold DEFAULT(col) to a constant. Apply the
	// key constraint before that happens, even for forward references.
	for _, name := range primaryKeys {
		if col := colMap[name]; col != nil {
			markPrimaryKeyNotNull(col)
		}
	}

	for _, pg := range pendingGenCols {
		var boundGenCol *plan.GeneratedCol
		var err error
		if pg.preserved != nil && pg.preserved.generated != nil {
			boundGenCol = proto.Clone(pg.preserved.generated).(*plan.GeneratedCol)
			if boundGenCol.Expr, err = adaptReplayedExpr(ctx.GetContext(), boundGenCol.Expr, typeChanges, pg.changedResult); err != nil {
				return err
			}
		} else {
			if replay != nil && replay.target != nil {
				targetCol := FindColumn(replay.target.Cols, pg.colName)
				if retainedGeneratedBinary(targetCol) {
					return retainedGeneratedBinaryReplayError(ctx.GetContext(), pg.colNameOrigin)
				}
				if retainedGeneratedPower(targetCol) {
					return retainedGeneratedPowerReplayError(ctx.GetContext(), pg.colNameOrigin)
				}
			}
			bindCtx := ddlExpressionContext(ctx, ctx.GetProcess().Ctx)
			source := crc32CopyColumn(replay, pg.colName)
			boundGenCol, err = buildGeneratedExpr(bindCtx, pg.def, pg.colType, allColDefs, ctx.GetProcess(), source)
			if err == nil && source != nil {
				err = preserveLegacyTemporalGeneratedAssignment(bindCtx, source.GetGeneratedCol(), boundGenCol, replay.target.Cols, allColDefs)
			}
		}
		if err != nil {
			return err
		}
		if exprReferencesColumn(boundGenCol.Expr, pg.colName, allColDefs) {
			return moerr.NewInvalidInputf(ctx.GetContext(), "generated column '%s' cannot refer to itself", pg.colNameOrigin)
		}
		if err := validateNoForwardGenRef(ctx.GetContext(), boundGenCol.Expr, pg.idx, allColDefs, isGeneratedCol); err != nil {
			return err
		}
		allColDefs[pg.idx].GeneratedCol = boundGenCol
	}

	if stmt.IsAsSelect {
		remapCTASColumnExprsToTableOrder(
			createTable.TableDef.Cols,
			allColDefs,
			sourceColumnDefs,
		)
		if err := finalizeCTASDefaults(ctx, createTable.TableDef.Cols); err != nil {
			return err
		}

		// Insert into the new table from the SELECT source.  The ordinary path
		// keeps the historical implicit target list.  A target-only dependency
		// path below uses an explicit source list so omitted target columns are
		// evaluated by the target INSERT implementation.
		var insertSqlBuilder strings.Builder
		targetFmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
		targetFmtCtx.WriteIdentifier(tree.Identifier(createTable.Database))
		targetFmtCtx.WriteByte('.')
		targetFmtCtx.WriteIdentifier(tree.Identifier(createTable.TableDef.Name))
		targetName := targetFmtCtx.String()

		cols := createTable.TableDef.Cols
		if ctasNeedsExplicitSourceProjection(cols, sourceColumnDefs) {
			// Target-only expression defaults are evaluated by the ordinary INSERT
			// default path.  Keeping them in this SELECT would bind references such
			// as b DEFAULT (a + 1) against the source query, where a does not exist,
			// and would also replay volatile defaults independently of their stored
			// row values.  Supply only source columns explicitly and omit every
			// target-only column so the target's dependency materializer owns them.
			sourceTargets := make([]struct {
				source *ColDef
				target *ColDef
			}, 0, len(sourceColumnDefs))
			for _, sourceCol := range sourceColumnDefs {
				finalCol := findCTASColumn(cols, sourceCol.Name)
				if finalCol == nil {
					return moerr.NewInvalidInputf(ctx.GetContext(),
						"CTAS source column '%s' is missing from the target", sourceCol.Name)
				}
				if finalCol.GeneratedCol == nil {
					sourceTargets = append(sourceTargets, struct {
						source *ColDef
						target *ColDef
					}{source: sourceCol, target: finalCol})
				}
			}
			if len(sourceTargets) == 0 {
				return moerr.NewInvalidInput(ctx.GetContext(),
					"CTAS cannot materialize source columns for a generated target")
			}
			writeCTASInsertPrefix(&insertSqlBuilder, stmt.CTASConflict, targetName)
			insertSqlBuilder.WriteString(" (")
			firstCol := true
			for _, sourceTarget := range sourceTargets {
				if !firstCol {
					insertSqlBuilder.WriteString(", ")
				}
				writeCTASIdentifier(&insertSqlBuilder, sourceTarget.target.Name)
				firstCol = false
			}
			insertSqlBuilder.WriteString(") select ")
			firstCol = true
			for _, sourceTarget := range sourceTargets {
				if !firstCol {
					insertSqlBuilder.WriteString(", ")
				}
				writeCTASIdentifier(&insertSqlBuilder, "__mo_ctas_source")
				insertSqlBuilder.WriteByte('.')
				writeCTASIdentifier(&insertSqlBuilder, sourceTarget.source.Name)
				firstCol = false
			}
		} else {
			writeCTASInsertPrefix(&insertSqlBuilder, stmt.CTASConflict, targetName)
			insertSqlBuilder.WriteString(" select ")
			firstCol := true
			for i := range cols {
				// Generated columns are computed by the target table. They are not
				// implicit INSERT targets, so do not add a placeholder before the
				// source projection. Otherwise a destination-only generated column
				// shifts the source columns and makes CTAS fail with a column-count
				// error.
				if cols[i].GeneratedCol != nil {
					continue
				}
				if !slices.ContainsFunc(asSelectCols, func(c *ColDef) bool { return c.Name == cols[i].Name }) {
					if !firstCol {
						insertSqlBuilder.WriteString(", ")
					}
					insertSqlBuilder.WriteString(defaultMap[cols[i].Name])
					firstCol = false
				}
			}
			if !firstCol {
				insertSqlBuilder.WriteString(", ")
			}
			// add all cols from select clause
			insertSqlBuilder.WriteString("*")
		}

		// from
		// The generated INSERT ... SELECT is re-parsed by the internal SQL
		// executor, which always parses in DEFAULT sql_mode (parsers.Parse
		// passes an empty mode) regardless of the session's mode. So string
		// literals here must be default-escaped: a backslash stored literally
		// under a NO_BACKSLASH_ESCAPES session is emitted doubled and the
		// default-mode reparse reduces it back to the original literal. Do
		// NOT make this formatting session-mode-aware unless the internal
		// executor's parse becomes session-mode-aware too (#24823).
		fmtCtx := tree.NewFmtCtx(
			dialect.MYSQL,
			tree.WithQuoteString(true),
			tree.WithQuoteIdentifier(),
		)
		stmt.AsSource.Format(fmtCtx)
		insertSqlBuilder.WriteString(fmt.Sprintf(" from (%s) as __mo_ctas_source", restoreIntervalSyntaxForCTAS(fmtCtx.String())))

		createTable.CreateAsSelectSql = insertSqlBuilder.String()
	}

	ordinals, replayChecks := TableDumpSchemaReplay(ctx.GetContext())
	checkTableName := createTable.TableDef.Name
	var checkNames *tableDumpCheckNameAllocator
	if replayChecks && len(pendingChecks) != 0 {
		checkNames = newTableDumpCheckNameAllocator(checkTableName, nil)
		for i, check := range pendingChecks {
			if check.name == "" || ordinals.IsLegacyGenerated(i, check.name) {
				checkNames.reserve("", ordinals.ForCheck(i))
			} else {
				checkNames.reserve(check.name, 0)
			}
		}
	}
	for position, check := range pendingChecks {
		if !check.enforced {
			return moerr.NewNotSupported(
				ctx.GetContext(),
				"NOT ENFORCED CHECK constraints",
			)
		}
		columnPos := -1
		if check.columnName != "" {
			columnPos = slices.IndexFunc(
				createTable.TableDef.Cols,
				func(col *ColDef) bool { return col.Name == check.columnName },
			)
			if columnPos == -1 {
				return moerr.NewInternalErrorf(
					ctx.GetContext(),
					"column check constraint references missing column '%s'",
					check.columnName,
				)
			}
		}
		checkName := check.name
		var generatedOrdinal uint32
		if checkName == "" || ordinals.IsLegacyGenerated(position, checkName) {
			// Unnamed CHECKs are named <table>_chk_<n>, unique to the owning
			// table.  Prefixing with the table name keeps names unique within
			// the schema, so information_schema metadata joins cannot associate
			// one table's expression with another table.
			generatedOrdinal = ordinals.ForCheck(position)
			if checkNames == nil {
				checkName = AutoCheckConstraintName(checkTableName, int(generatedOrdinal))
			} else {
				checkName, generatedOrdinal = checkNames.allocate(generatedOrdinal)
			}
		}
		if err := appendCheckDef(ctx, createTable.TableDef, checkName, check.expr, columnPos, generatedOrdinal); err != nil {
			return err
		}
	}

	// table must have one visible column
	if len(createTable.TableDef.Cols) == 0 {
		return moerr.NewTableMustHaveVisibleColumn(ctx.GetContext())
	}

	// add cluster table attribute
	if stmt.IsClusterTable {
		internal := defines.IsInternalExecutor(ctx.GetContext())
		colDef, has := colMap[util.GetClusterTableAttributeName()]
		if has && !internal {
			return moerr.NewInvalidInput(ctx.GetContext(), "the attribute account_id in the cluster table can not be defined directly by the user")
		}
		if has && colDef.Default.GetExpr() == nil {
			// SHOW CREATE renders the physical account_id column but deliberately
			// omits its storage-only default. TRUNCATE and unconditional DELETE
			// replay that DDL through the internal executor, so restore the
			// system-managed default before publishing the replacement table.
			colDef.Default = makeClusterTableAttributeDefault(colDef.Typ)
		}
		if !has {
			colType, err := getTypeFromAst(ctx.GetContext(), util.GetClusterTableAttributeType())
			if err != nil {
				return err
			}
			colDef := &ColDef{
				Name:    util.GetClusterTableAttributeName(),
				Alg:     plan.CompressType_Lz4,
				Typ:     colType,
				NotNull: true,
				Default: makeClusterTableAttributeDefault(colType),
				Comment: "the account_id added by the mo",
			}
			colMap[util.GetClusterTableAttributeName()] = colDef
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
		}
	}

	pkeyName := ""
	// If the primary key is explicitly defined in the ddl statement
	if len(primaryKeys) > 0 {
		for _, primaryKey := range primaryKeys {
			if _, ok := colMap[primaryKey]; !ok {
				return moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' doesn't exist in table", primaryKey)
			}
			// Reject VIRTUAL generated columns in PRIMARY KEY
			col := colMap[primaryKey]
			if err := rejectNativeUnicodePrimaryKey(ctx.GetContext(), col.Typ, col.OriginName); err != nil {
				return err
			}
			if col.GeneratedCol != nil && !col.GeneratedCol.IsStored {
				return moerr.NewNotSupported(ctx.GetContext(),
					fmt.Sprintf("defining a virtual generated column '%s' as primary key", col.OriginName))
			}
		}
		if len(primaryKeys) == 1 {
			pkeyName = primaryKeys[0]
			for _, col := range createTable.TableDef.Cols {
				if col.Name == pkeyName {
					col.Primary = true
					createTable.TableDef.Pkey = &PrimaryKeyDef{
						Names:       primaryKeys,
						PkeyColName: pkeyName,
					}
					break
				}
			}
		} else {
			// pkeyName = util.BuildCompositePrimaryKeyColumnName(primaryKeys)
			pkeyName = catalog.CPrimaryKeyColName
			colDef := MakeHiddenColDefByName(pkeyName)
			colDef.Primary = true
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
			colMap[pkeyName] = colDef

			pkeyDef := &PrimaryKeyDef{
				Names:       primaryKeys,
				PkeyColName: pkeyName,
				CompPkeyCol: colDef,
			}
			createTable.TableDef.Pkey = pkeyDef
		}
	} else {
		// If table does not have a explicit primary key in the ddl statement, a new hidden primary key column will be add,
		// which will not be sorted or used for any other purpose, but will only be used to add
		// locks to the Lock operator in pessimistic transaction mode.
		if !createTable.IsSystemExternalRel() {
			pkeyName = catalog.FakePrimaryKeyColName
			colDef := &ColDef{
				ColId:  uint64(len(createTable.TableDef.Cols)),
				Name:   pkeyName,
				Hidden: true,
				Typ: Type{
					Id:       int32(types.T_uint64),
					AutoIncr: true,
				},
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
				NotNull: true,
				Primary: true,
			}

			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
			colMap[pkeyName] = colDef

			createTable.TableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{pkeyName},
				PkeyColName: pkeyName,
			}

			idx := len(createTable.TableDef.Cols) - 1
			// FIXME: due to the special treatment of insert and update for composite primary key, cluster-by, the
			// hidden primary key cannot be placed in the last column, otherwise it will cause the columns sent to
			// tae will not match the definition of schema, resulting in panic.
			if createTable.TableDef.ClusterBy != nil &&
				len(stmt.ClusterByOption.ColumnList) > 1 {
				// we must swap hide pk and cluster_by
				createTable.TableDef.Cols[idx-1], createTable.TableDef.Cols[idx] = createTable.TableDef.Cols[idx], createTable.TableDef.Cols[idx-1]
			}
		}
	}

	// handle cluster by keys
	if stmt.ClusterByOption != nil {
		if stmt.Temporary {
			return moerr.NewNotSupported(ctx.GetContext(), "cluster by with temporary table is not support")
		}
		if len(primaryKeys) > 0 {
			return moerr.NewNotSupported(ctx.GetContext(), "cluster by with primary key is not support")
		}
		lenClusterBy := len(stmt.ClusterByOption.ColumnList)
		var clusterByKeys []string
		for i := 0; i < lenClusterBy; i++ {
			colName := stmt.ClusterByOption.ColumnList[i].ColName()
			col, ok := colMap[colName]
			if !ok {
				return moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' doesn't exist in table", stmt.ClusterByOption.ColumnList[i].ColNameOrigin())
			}
			if err := lowPrecisionKeyError(ctx.GetContext(), col.Typ.Id, stmt.ClusterByOption.ColumnList[i].ColNameOrigin(), "cluster"); err != nil {
				return err
			}
			clusterByKeys = append(clusterByKeys, colName)
		}

		if lenClusterBy == 1 {
			clusterByColName := clusterByKeys[0]
			for _, col := range createTable.TableDef.Cols {
				if col.Name == clusterByColName {
					col.ClusterBy = true
				}
			}

			createTable.TableDef.ClusterBy = &plan.ClusterByDef{
				Name: clusterByColName,
			}
		} else {
			clusterByColName := util.BuildCompositeClusterByColumnName(clusterByKeys)
			colDef := MakeHiddenColDefByName(clusterByColName)
			colDef.Default.NullAbility = true
			createTable.TableDef.Cols = append(createTable.TableDef.Cols, colDef)
			colMap[clusterByColName] = colDef

			createTable.TableDef.ClusterBy = &plan.ClusterByDef{
				Name:         clusterByColName,
				CompCbkeyCol: colDef,
			}
		}
	}

	// check Constraint Name (include index/ unique)
	for i, index := range secondaryIndexInfos {
		lowered, lowerErr := lowerFunctionalIndex(ctx, createTable.TableDef, index)
		if lowerErr != nil {
			return lowerErr
		}
		secondaryIndexInfos[i] = lowered
	}
	for _, col := range createTable.TableDef.Cols {
		colMap[col.Name] = col
	}
	err = checkConstraintNames(uniqueIndexInfos, secondaryIndexInfos, ctx.GetContext())
	if err != nil {
		return err
	}
	// Native UCA unique keys use the canonical physical comparison-key format.
	// This is a new-table-only capability: existing-table ALTER/CREATE INDEX
	// paths still call the legacy supportability wrapper and remain rejected.
	if hasNativeUnicodeUniqueIndex(uniqueIndexInfos, colMap) {
		if stmt.Temporary || stmt.IsClusterTable || stmt.IsAsSelect ||
			stmt.Param != nil || stmt.IcebergParam != nil || stmt.MongoDBParam != nil ||
			stmt.DataStreamParam != nil || stmt.ForeignParam != nil || stmt.KafkaParam != nil {
			return moerr.NewNotSupported(
				ctx.GetContext(),
				"native Unicode unique indexes require ordinary persistent tables",
			)
		}
		if len(fullTextIndexInfos) != 0 || hasUnsupportedNativeUnicodeSecondaryIndex(secondaryIndexInfos) {
			return moerr.NewNotSupported(
				ctx.GetContext(),
				"native Unicode unique indexes can only be combined with regular B-tree secondary indexes",
			)
		}
		if err := RequirePersistedProtocolVersionForAuthoring(
			ctx.GetContext(), ctx.GetProcess(), defines.MORPCVersion114,
		); err != nil {
			return err
		}
		createTable.TableDef.KeyFormat = collation.KeyFormatV1
		// Keep the native-unique contract visible after optimizer projection
		// prunes unrelated table columns from DML/scan shells.  This is the
		// durable schema revision marker; the indexed column itself remains the
		// authoritative proof on complete catalog definitions.
		createTable.TableDef.CollationVersion = uint32(collation.RevisionV1)
	}

	// build index table
	if len(uniqueIndexInfos) != 0 {
		err = buildUniqueIndexTable(createTable, uniqueIndexInfos, colMap, pkeyName, ctx)
		if err != nil {
			return err
		}
	}
	if len(fullTextIndexInfos) != 0 {
		err = buildFullTextIndexTable(createTable, fullTextIndexInfos, colMap, nil, pkeyName, ctx)
		if err != nil {
			return err
		}
	}
	if len(secondaryIndexInfos) != 0 {
		err = buildSecondaryIndexDef(createTable, secondaryIndexInfos, colMap, nil, pkeyName, ctx)
		if err != nil {
			return err
		}
	}

	// process self reference foreign keys after colDefs and indexes are processed.
	if len(fkDatasOfFKSelfRefer) > 0 {
		// for fk self refer. the column id of the tableDef is not ready.
		// setup fake column id to distinguish the columns
		for i, def := range createTable.TableDef.Cols {
			def.ColId = uint64(i)
		}
		for _, selfRefer := range fkDatasOfFKSelfRefer {
			if err := checkFkColsAreValid(ctx, selfRefer, createTable.TableDef); err != nil {
				return err
			}
			selfRefer.UpdateSql = getSqlForAddFkWithCatalogLayout(
				createTable.Database, createTable.TableDef.Name, selfRefer, selfRefer.catalogLayout)
			createTable.UpdateFkSqls = append(createTable.UpdateFkSqls, selfRefer.UpdateSql)
		}
	}

	// Temporary destinations live in the session namespace and cannot own or
	// receive foreign keys. Persistent same-name tables and forward references
	// must not be resolved while constructing a temporary table.
	skip := createTable.Temporary || IsFkBannedDatabase(createTable.Database)
	if !skip {
		// Existing relations are handled by the execution-time RelationExists
		// check. Their reverse foreign keys belong to the existing definition and
		// must never be validated against the ignored replacement definition.
		_, existingTableDef, err := ctx.Resolve(
			createTable.Database, createTable.TableDef.Name, nil, nil,
		)
		if err != nil {
			return err
		}
		if existingTableDef == nil {
			var fks map[FkReferKey]map[string][]*FkReferDef
			admission := cloneTargetAdmissionForPlanning(ctx, createTable.Database, createTable.TableDef.Name)
			// A CREATE in this set can make an incoming reference visible
			// to the next table. Stop reusing the empty inventory before
			// executing any statement that could publish foreign keys.
			if admission != nil && len(createTable.UpdateFkSqls) != 0 {
				admission.noReferences = false
			}
			if admission == nil || !admission.noReferences {
				fks, _, err = getFkReferredToWithCatalogLayout(ctx, createTable.Database, createTable.TableDef.Name)
				if err != nil {
					return err
				}
			}
			// for fk forward reference. the column id of the tableDef is not ready.
			// setup fake column id to distinguish the columns
			for i, def := range createTable.TableDef.Cols {
				def.ColId = uint64(i)
			}
			for rkey, fkDefs := range fks {
				// Self references are reconstructed by the outgoing sentinel owner.
				if rkey.Db == createTable.Database && rkey.Tbl == createTable.TableDef.Name {
					continue
				}
				for constraintName, defs := range fkDefs {
					data, err := buildFkDataOfForwardRefer(ctx, constraintName, defs, createTable)
					if err != nil {
						return err
					}
					info := &plan.ForeignKeyInfo{
						Db:           rkey.Db,
						Table:        rkey.Tbl,
						ColsReferred: data.ColsReferred,
						Def:          data.Def,
					}
					createTable.FksReferToMe = append(createTable.FksReferToMe, info)
				}
			}
		}
	}

	// #30282: reject ON DELETE/ON UPDATE SET NULL declared over NOT NULL child
	// columns (MySQL error 1830). Runs after the primary-key pass so implied
	// NOT NULL columns are caught as well. Recovery replay keeps the
	// historical (already accepted) layout buildable; a trusted physical
	// reconstruction of an owned table (TRUNCATE's drop-and-recreate and the
	// truncate-optimized unfiltered DELETE) reinstalls that same unchanged
	// layout and is not a newly authored constraint.
	if replay == nil && !trustedForeignKeyLayoutRebuild(ctx.GetContext()) {
		for i, fk := range createTable.TableDef.Fkeys {
			if i >= len(createTable.FkCols) || createTable.FkCols[i] == nil {
				break
			}
			if err := checkFkSetNullColumnsRequireNullable(ctx.GetContext(), createTable.TableDef.Cols, fk, createTable.FkCols[i].Cols); err != nil {
				return err
			}
		}
		for _, dfk := range allDeclaredFks {
			if err := checkFkGeneratedColumns(ctx.GetContext(), createTable.TableDef.Cols, dfk.def, dfk.cols, false); err != nil {
				return err
			}
		}
	}

	if replay == nil && !trustedForeignKeyLayoutRebuild(ctx.GetContext()) {
		if err := validateVirtualTimestampExpansion(ctx.GetContext(), createTable.TableDef); err != nil {
			return err
		}
	}
	return nil
}

func hasUnsupportedNativeUnicodeSecondaryIndex(indexInfos []*tree.Index) bool {
	for _, indexInfo := range indexInfos {
		if indexInfo == nil {
			return true
		}
		switch indexInfo.KeyType {
		case tree.INDEX_TYPE_INVALID, tree.INDEX_TYPE_BTREE:
		default:
			return true
		}
		if indexInfo.IndexOption != nil {
			switch indexInfo.IndexOption.IType {
			case tree.INDEX_TYPE_INVALID, tree.INDEX_TYPE_BTREE:
			default:
				return true
			}
		}
	}
	return false
}

// trustedForeignKeyLayoutRebuild reports whether the current CREATE physically
// reconstructs an owned table unchanged (TRUNCATE / truncate-optimized DELETE
// recreate reaching the internal executor with the bridge from
// StatementOption.WithTrustedForeignKeyLayout). Such statements reinstall a
// historical foreign-key layout rather than author a new constraint (#30282).
func trustedForeignKeyLayoutRebuild(gctx context.Context) bool {
	trusted, _ := gctx.Value(defines.TrustedForeignKeyLayout{}).(bool)
	return trusted
}

func findCTASColumn(cols []*ColDef, name string) *ColDef {
	for _, col := range cols {
		if col != nil && strings.EqualFold(col.Name, name) {
			return col
		}
	}
	return nil
}

func writeCTASIdentifier(builder *strings.Builder, name string) {
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
	fmtCtx.WriteIdentifier(tree.Identifier(name))
	builder.WriteString(fmtCtx.String())
}

func writeCTASInsertPrefix(builder *strings.Builder, conflict, targetName string) {
	switch conflict {
	case "ignore":
		builder.WriteString("insert ignore into ")
	case "replace":
		builder.WriteString("replace into ")
	default:
		builder.WriteString("insert into ")
	}
	builder.WriteString(targetName)
}

func ctasNeedsExplicitSourceProjection(cols, sourceCols []*ColDef) bool {
	sourceNames := make(map[string]struct{}, len(sourceCols))
	for _, col := range sourceCols {
		if col != nil {
			sourceNames[strings.ToLower(col.Name)] = struct{}{}
		}
	}
	for _, col := range cols {
		if col == nil || col.GeneratedCol != nil || col.Default == nil ||
			col.Default.Expr == nil {
			continue
		}
		if _, exists := sourceNames[strings.ToLower(col.Name)]; !exists &&
			exprHasLocalColumnRef(col.Default.Expr) {
			return true
		}
	}
	return false
}

// LegacyGeneratedCheckName is the spelling stored by released catalogs.
func LegacyGeneratedCheckName(ordinal uint32) string {
	return fmt.Sprintf("__mo_chk_%d", ordinal)
}

// AutoCheckConstraintName names an unnamed CHECK by its one-based position.
func AutoCheckConstraintName(tableName string, ordinal int) string {
	return fmt.Sprintf("%s_chk_%d", tableName, ordinal)
}

// Ordinary data-branch clones also run through ExecRestore, which sets both
// statement and process restore markers. The outer operation's clone level is
// authoritative: only a genuine restore should keep captured CHECK identities.
// Retain the marker fallback for callers without an outer clone context.
func preserveCheckNamesForRestore(ctx CompilerContext, cloneStmt *tree.CloneTable) bool {
	marked := cloneStmt != nil && cloneStmt.IsRestore
	if proc := ctx.GetProcess(); proc != nil && proc.GetSessionInfo() != nil {
		marked = marked || proc.GetSessionInfo().IsRestore
	}
	return IsCheckConstraintRestoreReplay(ctx.GetContext(), marked)
}

// IsCheckConstraintRestoreReplay shares the restore identity decision with
// execution. Ordinary data-branch clones also carry restore session markers;
// the outer clone level distinguishes a new owner from historical replay.
func IsCheckConstraintRestoreReplay(ctx context.Context, marked bool) bool {
	switch ctx.Value(tree.CloneLevelCtxKey{}) {
	case tree.NormalCloneLevelTable, tree.NormalCloneLevelDatabase,
		tree.NormalCloneLevelAccount, tree.NormalCloneLevelCluster:
		return false
	case tree.RestoreCloneLevelTable, tree.RestoreCloneLevelDatabase,
		tree.RestoreCloneLevelAccount, tree.RestoreCloneLevelCluster:
		return true
	}
	return marked
}

// renameCheckConstraintsForClone regenerates CHECK names for a table created
// from an existing table definition (CREATE TABLE LIKE): every CHECK from the
// source receives a fresh <target>_chk_<ordinal> name in definition order, so
// names stay unique per schema even when the source named its CHECKs
// explicitly.
func renameCheckConstraintsForClone(tableDef *plan.TableDef) {
	for i, check := range tableDef.Checks {
		if check == nil {
			continue
		}
		check.Name = AutoCheckConstraintName(tableDef.Name, i+1)
		check.GeneratedNameOrdinal = uint32(i + 1)
	}
}

func appendCheckDef(
	ctx CompilerContext,
	tableDef *TableDef,
	name string,
	astExpr tree.Expr,
	columnPos int,
	generatedOrdinal uint32,
) error {
	_, err := retryTableDumpRadixBinding(ctx.GetContext(), func(binding context.Context) (struct{}, error) {
		return struct{}{}, bindCheckDef(ctx, binding, tableDef, name, astExpr, columnPos, generatedOrdinal)
	})
	return err
}

func bindCheckDef(
	ctx CompilerContext,
	binding context.Context,
	tableDef *TableDef,
	name string,
	astExpr tree.Expr,
	columnPos int,
	generatedOrdinal uint32,
) error {
	if err := requireCheckConstraintProtocol(binding, ctx.GetProcess()); err != nil {
		return err
	}
	checkName := name
	if checkName == "" {
		checkName = LegacyGeneratedCheckName(uint32(len(tableDef.Checks) + 1))
	}
	if replay := ddlReplayForTable(binding, tableDef.Name); replay != nil {
		if preserved := replay.checks[strings.ToLower(checkName)]; preserved != nil {
			if containsLegacyCRC32(preserved.Check) {
				if err := RequirePersistedIPFunctionProtocolForAuthoring(binding, ctx.GetProcess(), preserved.Check); err != nil {
					return err
				}
			}
			for _, check := range tableDef.Checks {
				if strings.EqualFold(check.Name, checkName) {
					return moerr.NewInvalidInputf(binding, "duplicate check constraint name '%s'", checkName)
				}
			}
			copy := proto.Clone(preserved).(*plan.CheckDef)
			// a copied check stays bound to the source's column types
			var err error
			if copy.Check, err = adaptReplayedExpr(binding, copy.Check, replay.typeChanges(tableDef.Cols), nil); err != nil {
				return err
			}
			if err := validateCheckExpr(WithLegacyTableExpressionReplay(binding), tableDef, copy.Check, columnPos); err != nil {
				return err
			}
			tableDef.Checks = append(tableDef.Checks, copy)
			return nil
		}
	}
	if replay := ddlReplayForTable(binding, tableDef.Name); replay != nil && replay.target != nil {
		for _, check := range replay.target.Checks {
			if strings.EqualFold(check.Name, checkName) {
				generatedOrdinal = check.GeneratedNameOrdinal
				// Raw catalog coordinates belong to the old schema. Only replay
				// can preserve them after a reorder and verify input compatibility.
				if err := retainedCheckReplayError(binding, check); err != nil {
					return err
				}
			}
		}
	}
	colNames := make([]string, 0, len(tableDef.Cols))
	colTypes := make([]plan.Type, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		colNames = append(colNames, col.Name)
		colTypes = append(colTypes, col.Typ)
	}

	originSQL := formatCheckConstraintExpr(astExpr)
	canonicalStmt, err := parsers.ParseOne(
		binding,
		dialect.MYSQL,
		"select "+originSQL,
		1,
	)
	if err != nil {
		return err
	}
	defer canonicalStmt.Free()
	canonicalSelect, ok := canonicalStmt.(*tree.Select)
	if !ok {
		return moerr.NewInternalError(binding, "invalid canonical check constraint")
	}
	canonicalClause, ok := canonicalSelect.Select.(*tree.SelectClause)
	if !ok || len(canonicalClause.Exprs) != 1 {
		return moerr.NewInternalError(binding, "invalid canonical check constraint expression")
	}

	bindCtx := ddlExpressionContext(ctx, binding)
	if legacy, explicit := function.PersistedRadixBinding(binding); explicit {
		bindCtx = function.WithPersistedRadixBinding(bindCtx, legacy)
	}
	binder := NewGeneratedColBinder(bindCtx, colNames, colTypes)
	binder.enableCanonicalNameConstValueCast()
	if !tableDumpEnumSetOrdinalBinding(binding) {
		binder.enableDisplayMySQLSpecialTypes()
	}
	checkExpr, err := binder.bindPersistedExpr(canonicalClause.Exprs[0].Expr, 0, true)
	if err != nil {
		return err
	}
	// Explicit Boolean casts evaluate ENUM/SET storage truth in both session
	// modes, never the displayed label text; only the opt-in path synthesizes
	// the wrappers this recovery recognizes, so a raw-era table-dump binding and
	// every no-opt-in binder pass through unchanged.
	if binder.displayMySQLSpecialTypes {
		var walkErr error
		checkExpr, walkErr = restoreRawStorageUnderBooleanCast(binding, checkExpr)
		if walkErr != nil {
			return walkErr
		}
	}
	// A bare ENUM/SET column as the CHECK root keeps its raw storage reference:
	// CHECK(e)/CHECK(s) evaluates the same MySQL numeric truth on the stored
	// ordinal/bitmap the raw reference always carried, and the persisted
	// expression for that root stays identical to the markerless form,
	// including a SET member list.
	if raw, unwrapped := bareColumnDisplayRootToStorageRef(canonicalClause.Exprs[0].Expr, checkExpr, colNames, colTypes); unwrapped {
		checkExpr = raw
	}
	if err = preservePersistedFormatCompatibility(binding, checkExpr); err != nil {
		return err
	}
	if err = RequirePersistedIPFunctionProtocolForAuthoring(binding, ctx.GetProcess(), checkExpr); err != nil {
		return err
	}
	if err = rejectJSONSearchInPersistedExpr(binding, checkExpr); err != nil {
		return err
	}
	if err = validateCheckExpr(binding, tableDef, checkExpr, columnPos); err != nil {
		return err
	}
	if checkExpr.Typ.Id != int32(types.T_bool) {
		checkExpr, err = makePlan2CastExpr(
			binding,
			checkExpr,
			plan.Type{Id: int32(types.T_bool)},
		)
		if err != nil {
			return err
		}
	}
	if name == "" {
		name = LegacyGeneratedCheckName(uint32(len(tableDef.Checks) + 1))
	}
	if err := validateIdentifier(binding, name); err != nil {
		return err
	}
	for _, check := range tableDef.Checks {
		if check.Name == name {
			return moerr.NewInvalidInputf(binding, "duplicate check constraint name '%s'", name)
		}
	}
	tableDef.Checks = append(tableDef.Checks, &plan.CheckDef{
		Name:                 name,
		Check:                checkExpr,
		OriginSql:            originSQL,
		GeneratedNameOrdinal: generatedOrdinal,
	})
	return nil
}

// bareColumnDisplayRootToStorageRef reverses the display wrapper binding adds
// to a CHECK root that is exactly one bare ENUM/SET column reference. It
// fires only when the canonical expression is that column (optionally
// parenthesized), when the bound root is that column's own display wrapper,
// and when the wrapper carries the column's exact declaration; the returned
// reference keeps the full stored type, so the persisted markerless shape
// (including a SET member list) is unchanged. Every other root, including an
// explicitly authored conversion, is returned untouched.
func bareColumnDisplayRootToStorageRef(astRoot tree.Expr, bound *plan.Expr, colNames []string, colTypes []plan.Type) (*plan.Expr, bool) {
	col := mysqlSpecialSourceColumn(astRoot)
	if col == nil || col.NumParts > 1 {
		return bound, false
	}
	index := -1
	for i, c := range colNames {
		if c == col.ColName() {
			index = i
			break
		}
	}
	if index < 0 || index >= len(colTypes) || !isEnumOrSetPlanType(&colTypes[index]) {
		return bound, false
	}
	fn := bound.GetF()
	if !validMySQLSpecialDisplayCall(fn) {
		return bound, false
	}
	if !mysqlSpecialOrderTypesCompatible(&fn.Args[1].Typ, &colTypes[index]) {
		return bound, false
	}
	if _, ok := unwrapParenExpr(astRoot).(*tree.DefaultFunc); ok {
		if fn.Args[1].GetLit() == nil {
			return bound, false
		}
	} else {
		colRef := fn.Args[1].GetCol()
		if colRef == nil || colRef.RelPos != 0 || int(colRef.ColPos) != index {
			return bound, false
		}
	}
	return DeepCopyExpr(fn.Args[1]), true
}

func formatCheckConstraintExpr(expr tree.Expr) string {
	opts := []tree.FmtCtxOption{
		tree.WithSingleQuoteString(),
		tree.WithQuoteIdentifier(),
		tree.WithModeIndependentStringLiterals(),
	}
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, opts...)
	expr.Format(fmtCtx)
	return fmtCtx.String()
}

func validateCheckExpr(ctx context.Context, tableDef *TableDef, expr *plan.Expr, columnPos int) error {
	if expr == nil {
		return moerr.NewInvalidInput(ctx, "check constraint expression cannot be empty")
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		pos := int(e.Col.ColPos)
		if pos < 0 || pos >= len(tableDef.Cols) {
			return moerr.NewInvalidInput(ctx, "check constraint references an invalid column")
		}
		if columnPos >= 0 && pos != columnPos {
			return moerr.NewInvalidInputf(
				ctx,
				"column check constraint cannot refer to column '%s'",
				tableDef.Cols[pos].OriginName,
			)
		}
		if tableDef.Cols[pos].Typ.AutoIncr {
			return moerr.NewInvalidInputf(
				ctx,
				"check constraint cannot refer to auto-increment column '%s'",
				tableDef.Cols[pos].OriginName,
			)
		}
	case *plan.Expr_V:
		return moerr.NewInvalidInput(ctx, "check constraint cannot refer to a variable")
	case *plan.Expr_P:
		return moerr.NewInvalidInput(ctx, "check constraint cannot contain a parameter marker")
	case *plan.Expr_F:
		switch strings.ToLower(e.F.Func.ObjName) {
		case "connection_id",
			"current_account_id",
			"current_account_name",
			"current_role",
			"current_role_id",
			"current_role_name",
			"current_user",
			"current_user_id",
			"current_user_name",
			"database",
			"found_rows",
			"last_insert_id",
			"row_count",
			"session_user",
			"system_user",
			"user":
			return moerr.NewInvalidInputf(
				ctx,
				"check constraint cannot contain session-dependent function '%s'",
				e.F.Func.ObjName,
			)
		}
		if err := checkSchemaExprForVolatileFunc(ctx, expr, true); err != nil {
			return moerr.NewInvalidInputf(
				ctx,
				"check constraint cannot contain a non-deterministic function",
			)
		}
		for _, arg := range e.F.Args {
			if err := validateCheckExpr(ctx, tableDef, arg, columnPos); err != nil {
				return err
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if err := validateCheckExpr(ctx, tableDef, item, columnPos); err != nil {
				return err
			}
		}
	}
	return nil
}

func restoreIntervalSyntaxForCTAS(sql string) string {
	var out strings.Builder
	for i := 0; i < len(sql); {
		if sql[i] == '\'' || sql[i] == '"' {
			next := skipQuotedStringForCTAS(sql, i, sql[i])
			out.WriteString(sql[i:next])
			i = next
			continue
		}
		if sql[i] == '`' {
			next := skipBacktickIdentifierForCTAS(sql, i)
			out.WriteString(sql[i:next])
			i = next
			continue
		}
		if !hasIntervalKeywordAt(sql, i) {
			out.WriteByte(sql[i])
			i++
			continue
		}

		expr, unit, next, ok := parseIntervalCall(sql, i)
		if !ok || !isIntervalUnitToken(unit) {
			out.WriteByte(sql[i])
			i++
			continue
		}

		out.WriteString("interval ")
		out.WriteString(strings.TrimSpace(expr))
		out.WriteByte(' ')
		out.WriteString(strings.TrimSpace(unit))
		i = next
	}
	return out.String()
}

func parseIntervalCall(sql string, start int) (expr string, unit string, next int, ok bool) {
	const prefix = "interval("
	pos := start + len(prefix)
	depth := 1
	comma := -1

	for pos < len(sql) {
		ch := sql[pos]
		if ch == '\'' || ch == '"' {
			pos = skipQuotedStringForCTAS(sql, pos, ch)
			continue
		}
		if ch == '`' {
			pos = skipBacktickIdentifierForCTAS(sql, pos)
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				if comma == -1 {
					return "", "", 0, false
				}
				return sql[start+len(prefix) : comma], sql[comma+1 : pos], pos + 1, true
			}
		case ',':
			if depth == 1 && comma == -1 {
				comma = pos
			}
		}
		pos++
	}
	return "", "", 0, false
}

func hasIntervalKeywordAt(sql string, start int) bool {
	const keyword = "interval"
	end := start + len(keyword)
	if end >= len(sql) || sql[end] != '(' || !strings.EqualFold(sql[start:end], keyword) {
		return false
	}
	return start == 0 || !isSQLIdentifierByte(sql[start-1])
}

func isSQLIdentifierByte(ch byte) bool {
	return ch >= 0x80 || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' ||
		ch >= '0' && ch <= '9' || ch == '_' || ch == '$'
}

func skipQuotedStringForCTAS(sql string, start int, quote byte) int {
	for pos := start + 1; pos < len(sql); pos++ {
		if sql[pos] == '\\' {
			if pos+1 < len(sql) {
				pos++
			}
			continue
		}
		if sql[pos] != quote {
			continue
		}
		if pos+1 < len(sql) && sql[pos+1] == quote {
			pos++
			continue
		}
		return pos + 1
	}
	return len(sql)
}

func skipBacktickIdentifierForCTAS(sql string, start int) int {
	for pos := start + 1; pos < len(sql); pos++ {
		if sql[pos] != '`' {
			continue
		}
		if pos+1 < len(sql) && sql[pos+1] == '`' {
			pos++
			continue
		}
		return pos + 1
	}
	return len(sql)
}

func isIntervalUnitToken(unit string) bool {
	switch strings.ToLower(strings.Trim(strings.TrimSpace(unit), "`'\"")) {
	case "microsecond", "second", "minute", "hour", "day", "week", "month", "quarter", "year",
		"second_microsecond", "minute_microsecond", "minute_second", "hour_microsecond",
		"hour_second", "hour_minute", "day_microsecond", "day_second", "day_minute",
		"day_hour", "year_month":
		return true
	default:
		return false
	}
}

func getRefAction(typ tree.ReferenceOptionType) plan.ForeignKeyDef_RefAction {
	switch typ {
	case tree.REFERENCE_OPTION_CASCADE:
		return plan.ForeignKeyDef_CASCADE
	case tree.REFERENCE_OPTION_NO_ACTION:
		return plan.ForeignKeyDef_NO_ACTION
	case tree.REFERENCE_OPTION_RESTRICT:
		return plan.ForeignKeyDef_RESTRICT
	case tree.REFERENCE_OPTION_SET_NULL:
		return plan.ForeignKeyDef_SET_NULL
	case tree.REFERENCE_OPTION_SET_DEFAULT:
		return plan.ForeignKeyDef_SET_DEFAULT
	default:
		return plan.ForeignKeyDef_RESTRICT
	}
}

// buildFullTextIndexTable routes each fulltext index through the
// fulltext plugin's plan.BuildFullTextIndexDefs hook (lifted body
// lives at pkg/fulltext/plugin/plan/schema.go). It keeps the
// batched, in-place-append signature the legacy callers used.
func buildFullTextIndexTable(createTable *plan.CreateTable, indexInfos []*tree.FullTextIndex, colMap map[string]*ColDef, existedIndexes []*plan.IndexDef, pkeyName string, ctx CompilerContext) error {
	if err := checkFulltextEngineConflict(indexInfos, existedIndexes, ctx); err != nil {
		return err
	}
	for _, indexInfo := range indexInfos {
		// CREATE FULLTEXT2 INDEX (IsV2) routes to the distinct fulltext2 plugin;
		// classic CREATE FULLTEXT INDEX to the fulltext plugin.
		algo := catalog.MOIndexFullTextAlgo.ToString()
		if indexInfo.IsV2 {
			algo = catalog.MoIndexFullText2Algo.ToString()
		}
		p, ok := indexplugin.Get(algo)
		if !ok {
			return moerr.NewInternalErrorNoCtx(algo + " plugin not registered")
		}
		idxDefs, tblDefs, err := p.Plan().BuildFullTextIndexDefs(
			ctx, indexInfo, colMap, existedIndexes, pkeyName,
		)
		if err != nil {
			return err
		}
		for _, def := range idxDefs {
			if def != nil {
				def.KeyFormat = createTable.TableDef.KeyFormat
			}
		}
		for _, def := range tblDefs {
			if def != nil {
				def.KeyFormat = createTable.TableDef.KeyFormat
			}
		}
		// Capture the plugin's build-time session vars (BuildSessionVars) into each
		// index def's algo_params.session_vars — mirroring CreateIndexDef's vector
		// path — so background builds (idxcron reindex, ISCP async, clone/restore)
		// reproduce the create-time config. fulltext2 pins lower_case_table_names;
		// classic fulltext's BuildSessionVars returns nil, so this is a no-op there.
		if ctx != nil {
			if names := p.Catalog().BuildSessionVars(); len(names) > 0 {
				sv, cerr := compileplugin.CaptureVars(ctx.ResolveVariable, names)
				if cerr != nil {
					return cerr
				}
				if len(sv) > 0 {
					for _, idxDef := range idxDefs {
						flat := map[string]string{}
						if idxDef.IndexAlgoParams != "" {
							if flat, err = catalog.IndexParamsStringToMap(idxDef.IndexAlgoParams); err != nil {
								return err
							}
						}
						if idxDef.IndexAlgoParams, err = catalog.IndexParamsMapToJsonStringWithSessionVars(flat, sv); err != nil {
							return err
						}
					}
				}
			}
		}
		setIndexDefsVisibility(idxDefs, indexInfo.IndexOption)
		createTable.IndexTables = append(createTable.IndexTables, tblDefs...)
		createTable.TableDef.Indexes = append(createTable.TableDef.Indexes, idxDefs...)
	}
	return nil
}

// ftColSetKey is an order-independent key for a fulltext index's column set, so
// MATCH(a,b) and MATCH(b,a) map to the same key.
func ftColSetKey(cols []string) string {
	c := append([]string(nil), cols...)
	slices.Sort(c)
	return strings.Join(c, "\x00")
}

// checkFulltextEngineConflict rejects creating a classic FULLTEXT and a FULLTEXT2
// index over the SAME column set — on the same table they would both resolve the same
// MATCH(...) verb, so the engine (classic SQL fulltext vs WAND positional) that answers
// the query would depend on index enumeration order and could flip across DDL/catalog
// reloads, giving inconsistent scores/rows. This covers CREATE TABLE (all indexes in
// indexInfos, existedIndexes nil) and CREATE INDEX / ALTER ADD (one new index vs the
// table's existing indexes) since every fulltext creation routes through here.
func checkFulltextEngineConflict(indexInfos []*tree.FullTextIndex, existedIndexes []*plan.IndexDef, ctx CompilerContext) error {
	// colSet -> the fulltext engine (isV2) already claiming it (existing indexes).
	engine := make(map[string]bool)
	for _, idx := range existedIndexes {
		v2 := catalog.IsFullText2IndexAlgo(idx.IndexAlgo)
		if !v2 && !catalog.IsFullTextIndexAlgo(idx.IndexAlgo) {
			continue
		}
		engine[ftColSetKey(idx.Parts)] = v2
	}
	for _, info := range indexInfos {
		cols := make([]string, 0, len(info.KeyParts))
		for _, kp := range info.KeyParts {
			cols = append(cols, kp.ColName.ColName())
		}
		key := ftColSetKey(cols)
		if prev, ok := engine[key]; ok && prev != info.IsV2 {
			return moerr.NewInvalidInput(ctx.GetContext(),
				"cannot create both a FULLTEXT and a FULLTEXT2 index on the same column(s); drop the existing one first")
		}
		engine[key] = info.IsV2 // also catches two conflicting indexes in one CREATE TABLE
	}
	return nil
}

func buildUniqueIndexTable(createTable *plan.CreateTable, indexInfos []*tree.UniqueIndex, colMap map[string]*ColDef, pkeyName string, ctx CompilerContext) error {
	for _, indexInfo := range indexInfos {
		indexDef := &plan.IndexDef{}
		indexDef.Unique = true

		indexTableName, err := util.BuildIndexTableName(ctx.GetContext(), true)

		if err != nil {
			return err
		}
		tableDef := &TableDef{
			Name:      indexTableName,
			KeyFormat: createTable.TableDef.KeyFormat,
		}
		indexDef.KeyFormat = createTable.TableDef.KeyFormat
		indexParts := make([]string, 0)

		for _, keyPart := range indexInfo.KeyParts {
			nameOrigin := keyPart.ColName.ColNameOrigin()
			name := keyPart.ColName.ColName()
			if _, ok := colMap[name]; !ok {
				return moerr.NewErrKeyColumnDoesNotExist(ctx.GetContext(), nameOrigin)
			}
			if err := checkIndexColumnSupportabilityWithKeyFormat(
				ctx.GetContext(), colMap[name], keyPart, "unique", tableDef.KeyFormat,
			); err != nil {
				return err
			}

			indexParts = append(indexParts, name)
		}

		var keyName string
		if len(indexInfo.KeyParts) == 1 {
			keyName = catalog.IndexTableIndexColName
			keyPart := indexInfo.KeyParts[0]
			colName := keyPart.ColName.ColName()
			colDef := &ColDef{
				Name: keyName,
				Alg:  plan.CompressType_Lz4,
				Typ:  indexTableKeyTypeForSinglePartWithFormat(colMap[colName], keyPart, tableDef.KeyFormat),
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
			}
			tableDef.Cols = append(tableDef.Cols, colDef)
			tableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{keyName},
				PkeyColName: keyName,
			}
		} else {
			keyName = catalog.IndexTableIndexColName
			colDef := &ColDef{
				Name: keyName,
				Alg:  plan.CompressType_Lz4,
				Typ:  makeHiddenColTyp(),
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
			}
			tableDef.Cols = append(tableDef.Cols, colDef)
			tableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{keyName},
				PkeyColName: keyName,
			}
		}
		if pkeyName != "" {
			colDef := &ColDef{
				Name: catalog.IndexTablePrimaryColName,
				Alg:  plan.CompressType_Lz4,
				Typ:  indexTablePrimaryKeyPayloadType(colMap[pkeyName].Typ),
				Default: &plan.Default{
					NullAbility:  false,
					Expr:         nil,
					OriginString: "",
				},
			}
			tableDef.Cols = append(tableDef.Cols, colDef)
		}

		properties := []*plan.Property{
			{
				Key:   catalog.SystemRelAttr_Kind,
				Value: catalog.SystemIndexRel,
			},
		}
		tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			}})

		// indexDef.IndexName = indexInfo.Name
		indexDef.IndexName = indexInfo.GetIndexName()
		indexDef.IndexTableName = indexTableName
		indexDef.Parts = indexParts
		indexDef.TableExist = true
		setIndexDefVisibility(indexDef, indexInfo.IndexOption)
		if indexInfo.IndexOption != nil {
			indexDef.Comment = indexInfo.IndexOption.Comment
		} else {
			indexDef.Comment = ""
		}
		indexDef.IndexAlgoParams, err = addIndexPrefixLengthsToParams(ctx, indexDef.IndexAlgoParams, indexInfo.KeyParts)
		if err != nil {
			return err
		}
		indexDef.IndexAlgoParams, err = catalog.AddIndexKeyPartOrderToParams(indexDef.IndexAlgoParams, indexInfo.KeyParts)
		if err != nil {
			return err
		}
		createTable.IndexTables = append(createTable.IndexTables, tableDef)
		createTable.TableDef.Indexes = append(createTable.TableDef.Indexes, indexDef)
	}
	return nil
}

// buildIndexAlgoParams converts the parsed CREATE INDEX options into the
// algo_params JSON. Per-algo parameter rules live in each index plugin's
// Catalog().ParamsFromTree hook; non-plugin algorithms (btree/rtree/master)
// fall through to catalog (which produces no algo_params for them).
func buildIndexAlgoParams(indexInfo *tree.Index) (string, error) {
	if p, ok := indexplugin.Get(indexInfo.KeyType.ToString()); ok {
		res, err := p.Catalog().ParamsFromTree(indexInfo)
		if err != nil {
			return "", err
		}
		if len(res) == 0 {
			return "", nil
		}
		return catalog.IndexParamsMapToJsonString(res)
	}
	return catalog.IndexParamsToJsonString(indexInfo)
}

func addIndexPrefixLengthsToParams(ctx CompilerContext, indexParams string, keyParts []*tree.KeyPart) (string, error) {
	for _, keyPart := range keyParts {
		if keyPart == nil || keyPart.ColName == nil || keyPart.Length <= 0 {
			continue
		}
		if err := requirePrefixIndexV2Protocol(
			ctx.GetContext(), ctx.GetProcess(), keyPart.ColName.ColName(),
		); err != nil {
			return "", err
		}
	}
	return catalog.AddIndexPrefixLengthsToParams(indexParams, keyParts)
}

func buildSecondaryIndexDef(createTable *plan.CreateTable, indexInfos []*tree.Index, colMap map[string]*ColDef, existedIndexes []*plan.IndexDef, pkeyName string, ctx CompilerContext) (err error) {
	if len(pkeyName) == 0 {
		return moerr.NewInternalErrorNoCtx("primary key cannot be empty for secondary index")
	}

	for _, indexInfo := range indexInfos {
		err = checkIndexKeypartSupportability(ctx.GetContext(), indexInfo.KeyParts)
		if err != nil {
			return err
		}
		if err = checkSpatialIndexColumnSupport(ctx, indexInfo, colMap); err != nil {
			return err
		}

		var indexDef []*plan.IndexDef
		var tableDef []*TableDef
		switch indexInfo.KeyType {
		case tree.INDEX_TYPE_BTREE, tree.INDEX_TYPE_INVALID, tree.INDEX_TYPE_RTREE:
			indexDef, tableDef, err = buildRegularSecondaryIndexDef(ctx, indexInfo, colMap, pkeyName, createTable.TableDef.KeyFormat)
		case tree.INDEX_TYPE_MASTER:
			indexDef, tableDef, err = buildMasterSecondaryIndexDef(ctx, indexInfo, colMap, pkeyName, createTable.TableDef.KeyFormat)
		default:
			// Vector-index algorithms live in pkg/vectorindex/<algo>/plugin/plan
			// (BuildSecondaryIndexDefs). Any KeyType registered with the
			// plugin registry is supported; anything else is rejected.
			if p, ok := indexplugin.Get(indexInfo.KeyType.ToString()); ok {
				// CREATE TABLE builds indexes in this loop. ALTER and CREATE INDEX
				// supply the current table's indexes separately.
				priorIndexes := existedIndexes
				if priorIndexes == nil {
					priorIndexes = createTable.TableDef.Indexes
				}
				indexDef, tableDef, err = p.Plan().BuildSecondaryIndexDefs(ctx, indexInfo, colMap, priorIndexes, pkeyName)
			} else {
				return moerr.NewInvalidInputNoCtxf("unsupported index type: %s", indexInfo.KeyType.ToString())
			}
		}

		if err != nil {
			return err
		}
		for _, def := range indexDef {
			if def != nil {
				def.KeyFormat = createTable.TableDef.KeyFormat
			}
		}
		for _, def := range tableDef {
			if def != nil {
				def.KeyFormat = createTable.TableDef.KeyFormat
			}
		}
		setIndexDefsVisibility(indexDef, indexInfo.IndexOption)
		createTable.IndexTables = append(createTable.IndexTables, tableDef...)
		createTable.TableDef.Indexes = append(createTable.TableDef.Indexes, indexDef...)

	}
	return nil
}

func setIndexDefsVisibility(indexDefs []*plan.IndexDef, option *tree.IndexOption) {
	for _, indexDef := range indexDefs {
		setIndexDefVisibility(indexDef, option)
	}
}

func setIndexDefVisibility(indexDef *plan.IndexDef, option *tree.IndexOption) {
	catalog.SetIndexVisibility(indexDef, option == nil || option.Visible != tree.VISIBLE_TYPE_INVISIBLE)
}

func checkSpatialIndexColumnSupport(ctx CompilerContext, indexInfo *tree.Index, colMap map[string]*ColDef) error {
	if indexInfo.KeyType != tree.INDEX_TYPE_RTREE {
		return nil
	}
	if len(indexInfo.KeyParts) != 1 {
		return moerr.NewNotSupported(ctx.GetContext(), "SPATIAL INDEX only supports a single GEOMETRY column")
	}

	name := indexInfo.KeyParts[0].ColName.ColName()
	nameOrigin := indexInfo.KeyParts[0].ColName.ColNameOrigin()
	col, ok := colMap[name]
	if !ok {
		return moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' is not exist", nameOrigin)
	}
	if !isGeometryPlanType(&col.Typ) {
		return moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("SPATIAL INDEX can only be created on GEOMETRY column '%s'", nameOrigin))
	}
	return nil
}

// buildMasterSecondaryIndexDef will create hidden internal table with schema.
//
// create table __mo_index_secondary_xxx (
//
//	__mo_index_idx_col varchar,
//	__mo_index_pri_col src_pk_type,
//	primary key __mo_index_idx_col,
//
// )
func buildMasterSecondaryIndexDef(ctx CompilerContext, indexInfo *tree.Index, colMap map[string]*ColDef, pkeyName string, keyFormat uint32) ([]*plan.IndexDef, []*TableDef, error) {
	// 1. indexDef init
	indexDef := &plan.IndexDef{}
	indexDef.Unique = false

	// 2. tableDef init
	indexTableName, err := util.BuildIndexTableName(ctx.GetContext(), false)
	if err != nil {
		return nil, nil, err
	}
	tableDef := &TableDef{
		Name:      indexTableName,
		KeyFormat: keyFormat,
	}
	indexDef.KeyFormat = keyFormat

	nameCount := make(map[string]int)
	// Note: Index Parts will store the ColName, as Parts is used to populate mo_index_table.
	// However, when inserting Index, we convert Parts (ie ColName) to ColIdx.
	indexParts := make([]string, 0)

	for _, keyPart := range indexInfo.KeyParts {
		nameOrigin := keyPart.ColName.ColNameOrigin()
		name := keyPart.ColName.ColName()
		if _, ok := colMap[name]; !ok {
			return nil, nil, moerr.NewInvalidInputf(ctx.GetContext(), "column '%s' is not exist", nameOrigin)
		}
		if colMap[name].Typ.Id != int32(types.T_varchar) {
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("column '%s' is not varchar type.", nameOrigin))
		}
		indexParts = append(indexParts, name)
	}

	var keyName = catalog.MasterIndexTableIndexColName
	colDef := &ColDef{
		Name: keyName,
		Alg:  plan.CompressType_Lz4,
		Typ:  makeHiddenColTyp(),
		Default: &plan.Default{
			NullAbility:  false,
			Expr:         nil,
			OriginString: "",
		},
	}
	tableDef.Cols = append(tableDef.Cols, colDef)
	tableDef.Pkey = &PrimaryKeyDef{
		Names:       []string{keyName},
		PkeyColName: keyName,
	}
	if pkeyName != "" {
		pkColDef := &ColDef{
			Name: catalog.MasterIndexTablePrimaryColName,
			Alg:  plan.CompressType_Lz4,
			Typ:  indexTablePrimaryKeyPayloadType(colMap[pkeyName].Typ),
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, pkColDef)
	}

	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemIndexRel,
		},
	}
	tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		}})

	if indexInfo.Name == "" {
		firstPart := indexInfo.KeyParts[0].ColName.ColName()
		nameCount[firstPart]++
		count := nameCount[firstPart]
		indexName := firstPart
		if count > 1 {
			indexName = firstPart + "_" + strconv.Itoa(count)
		}
		indexDef.IndexName = indexName
	} else {
		indexDef.IndexName = indexInfo.Name
	}

	indexDef.IndexTableName = indexTableName
	indexDef.Parts = indexParts
	indexDef.TableExist = true
	indexDef.IndexAlgo = indexInfo.KeyType.ToString()
	indexDef.IndexAlgoTableType = ""

	if indexInfo.IndexOption != nil {
		indexDef.Comment = indexInfo.IndexOption.Comment

		params, err := buildIndexAlgoParams(indexInfo)
		if err != nil {
			return nil, nil, err
		}
		indexDef.IndexAlgoParams = params
	} else {
		indexDef.Comment = ""
		indexDef.IndexAlgoParams = ""
	}
	indexDef.IndexAlgoParams, err = addIndexPrefixLengthsToParams(ctx, indexDef.IndexAlgoParams, indexInfo.KeyParts)
	if err != nil {
		return nil, nil, err
	}
	return []*plan.IndexDef{indexDef}, []*TableDef{tableDef}, nil
}

// buildRegularSecondingIndexDef will create a hidden index table with schema
//
// when number of primary key == 1
//
// create table __mo_index_secondary_xxx (
//
//	__mo_index_idx_col src_pk_type,
//	__mo_index_pri_col src_pk_type,
//	primary key __mo_index_idx_col,
//
// )
//
// when number of primary key > 1
//
// create table __mo_index_secondary_xxx (
//
//	__mo_index_idx_col varchar,
//	__mo_index_pri_col src_pk_type,
//	primary key __mo_index_idx_col,
//
// )
func buildRegularSecondaryIndexDef(ctx CompilerContext, indexInfo *tree.Index, colMap map[string]*ColDef, pkeyName string, keyFormat uint32) ([]*plan.IndexDef, []*TableDef, error) {

	// 1. indexDef init
	indexDef := &plan.IndexDef{}
	indexDef.Unique = false
	spatialIndex := indexInfo.KeyType == tree.INDEX_TYPE_RTREE

	// 2. tableDef init
	indexTableName, err := util.BuildIndexTableName(ctx.GetContext(), false)
	if err != nil {
		return nil, nil, err
	}
	tableDef := &TableDef{
		Name:      indexTableName,
		KeyFormat: keyFormat,
	}
	indexDef.KeyFormat = keyFormat

	nameCount := make(map[string]int)
	indexParts := make([]string, 0)

	isPkAlreadyPresentInIndexParts := false
	hasPrefixedPkInIndexParts := false
	for _, keyPart := range indexInfo.KeyParts {
		name := keyPart.ColName.ColName()
		if _, ok := colMap[name]; !ok {
			return nil, nil, moerr.NewErrKeyColumnDoesNotExist(ctx.GetContext(), keyPart.ColName.ColNameOrigin())
		}
		indexKind := "secondary"
		if indexInfo.KeyType == tree.INDEX_TYPE_RTREE {
			indexKind = "rtree"
		}
		if err := checkIndexColumnSupportability(ctx.GetContext(), colMap[name], keyPart, indexKind); err != nil {
			return nil, nil, err
		}

		if strings.Compare(name, pkeyName) == 0 || catalog.IsAlias(name) {
			if keyFormat == collation.KeyFormatV1 && keyPart.Length > 0 && !catalog.IsAlias(name) {
				hasPrefixedPkInIndexParts = true
			} else {
				isPkAlreadyPresentInIndexParts = true
			}
		}
		indexParts = append(indexParts, name)
	}

	// On V1 tables, a prefixed primary-key column truncates base-row identity,
	// and prefix lengths in IndexAlgoParams apply by logical column name across
	// non-alias parts. Append the unprefixed PK alias so hidden secondary rows
	// remain uniquely keyed by the full primary key. Keep legacy KeyFormat == 0
	// metadata unchanged for rolling-upgrade compatibility.
	if !isPkAlreadyPresentInIndexParts || hasPrefixedPkInIndexParts {
		indexParts = append(indexParts, catalog.CreateAlias(pkeyName))
	}

	var keyName string
	if len(indexParts) == 1 {
		// This means indexParts only contains the primary key column
		keyName = catalog.IndexTableIndexColName
		colDef := &ColDef{
			Name: keyName,
			Alg:  plan.CompressType_Lz4,
			// Keep legacy primary-key payloads unchanged. A versioned
			// Unicode key is opaque binary, just like the unique-index
			// hidden table above; otherwise a storage consumer can apply the
			// source collation a second time.
			Typ: indexTablePrimaryKeyTypeWithFormat(colMap[pkeyName], keyFormat),
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, colDef)
		tableDef.Pkey = &PrimaryKeyDef{
			Names:       []string{keyName},
			PkeyColName: keyName,
		}
	} else {
		keyName = catalog.IndexTableIndexColName
		idxColType := makeHiddenColTyp()
		if spatialIndex {
			idxColType = colMap[indexParts[0]].Typ
		}
		colDef := &ColDef{
			Name: keyName,
			Alg:  plan.CompressType_Lz4,
			Typ:  idxColType,
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, colDef)
		tableDef.Pkey = &PrimaryKeyDef{
			Names:       []string{keyName},
			PkeyColName: keyName,
		}
	}
	if pkeyName != "" {
		colDef := &ColDef{
			Name: catalog.IndexTablePrimaryColName,
			Alg:  plan.CompressType_Lz4,
			Typ:  indexTablePrimaryKeyPayloadType(colMap[pkeyName].Typ),
			Default: &plan.Default{
				NullAbility:  false,
				Expr:         nil,
				OriginString: "",
			},
		}
		tableDef.Cols = append(tableDef.Cols, colDef)
		if spatialIndex {
			tableDef.Pkey = &PrimaryKeyDef{
				Names:       []string{catalog.IndexTablePrimaryColName},
				PkeyColName: catalog.IndexTablePrimaryColName,
			}
		}
	}

	properties := []*plan.Property{
		{
			Key:   catalog.SystemRelAttr_Kind,
			Value: catalog.SystemIndexRel,
		},
	}
	tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{
			Properties: &plan.PropertiesDef{
				Properties: properties,
			},
		}})

	if indexInfo.Name == "" {
		firstPart := indexInfo.KeyParts[0].ColName.ColName()
		nameCount[firstPart]++
		count := nameCount[firstPart]
		indexName := firstPart
		if count > 1 {
			indexName = firstPart + "_" + strconv.Itoa(count)
		}
		indexDef.IndexName = indexName
	} else {
		indexDef.IndexName = indexInfo.Name
	}

	indexDef.IndexTableName = indexTableName
	indexDef.Parts = indexParts
	indexDef.TableExist = true
	indexDef.IndexAlgo = indexInfo.KeyType.ToString()
	indexDef.IndexAlgoTableType = ""

	if indexInfo.IndexOption != nil {
		indexDef.Comment = indexInfo.IndexOption.Comment

		params, err := buildIndexAlgoParams(indexInfo)
		if err != nil {
			return nil, nil, err
		}
		indexDef.IndexAlgoParams = params
	} else {
		indexDef.Comment = ""
		indexDef.IndexAlgoParams = ""
	}
	indexDef.IndexAlgoParams, err = addIndexPrefixLengthsToParams(ctx, indexDef.IndexAlgoParams, indexInfo.KeyParts)
	if err != nil {
		return nil, nil, err
	}
	if !spatialIndex {
		indexDef.IndexAlgoParams, err = catalog.AddIndexKeyPartOrderToParams(indexDef.IndexAlgoParams, indexInfo.KeyParts)
		if err != nil {
			return nil, nil, err
		}
	}
	return []*plan.IndexDef{indexDef}, []*TableDef{tableDef}, nil
}

// buildIvfFlatSecondIndexDef create three internal tables
//
// with the following schemas,
//
// create __mo_secondary_metadata (
//	__mo_index_key varchar,
//	__mo_index_val varhcar,
// 	primary key __mo_index_key,
// )
//
// create __mo_secondary_centroids (
//	__mo_index_centroid_version bigint,
//	__mo_index_centroid_id bigint,
//	__mo_index_centroid vecf32 or vecf64,
//	primary key (__mo_index_centroid_version, __mo_index_centroid_id),
// )
// create __mo_seconary_entries (
//	__mo_index_centroid_fk_version bigint,
//	__mo_index_centroid_fk_id bigint,
//	__mo_index_pri_col src_pk_type,
//	__mo_index_centroid_fk_entry vecf32 or vecf64,
//	primary key (__mo_index_centriod_fk_version, __mo_index_centroid_fk_id, __mo_index_pri_col)
// )

// validateIncludeColumns enforces DDL-time rules for INCLUDE columns on GPU
// vector (CAGRA / IVF-PQ) indexes. The execute-time path in
// filter_helper_gpu.go validates types lazily, so without this check a bogus
// CREATE INDEX ... INCLUDE (...) only breaks at the first INSERT. Failing up
// front gives users a clear, immediate error.
//
// Rules:
//   - each INCLUDE column must exist on the base table
//   - column type must be one the GPU FilterStore accepts: int32, int64,
//     float32, float64. VARCHAR is NOT accepted — the executor path expects a
//     pre-hashed uint64 and the DDL-side hashing pipeline is not wired in
//     yet, so reject it here until that support lands.
//   - INCLUDE columns must not duplicate each other or the indexed vector
//     column.
//   - INCLUDE must not contain the primary key column. PK predicates are
//     pushed down automatically via the reserved __mo_pk_host_id virtual
//     column (pkg/sql/plan/filter_predicate.go), which evaluates against the
//     index's host_ids array. Listing the PK as an INCLUDE column would
//     duplicate the PK values in filter_host_ for no benefit — the planner
//     would route the predicate to host_ids anyway.
func validateIncludeColumns(ctx CompilerContext,
	includeCols []*tree.UnresolvedName,
	colMap map[string]*ColDef,
	vecColName string,
	pkeyName string,
	supportedTypes []types.T) error {
	if len(includeCols) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(includeCols))
	for _, uc := range includeCols {
		name := uc.ColName()
		origin := uc.ColNameOrigin()
		if name == "" {
			return moerr.NewInvalidInputf(ctx.GetContext(), "INCLUDE column name cannot be empty")
		}
		if name == vecColName {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"INCLUDE column '%s' cannot be the indexed vector column", origin)
		}
		if pkeyName != "" && name == pkeyName {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"INCLUDE column '%s' must not be the primary key; "+
					"predicates on the pk are pushed down automatically via the "+
					"__mo_pk_host_id virtual column, so listing it here only "+
					"duplicates storage", origin)
		}
		if _, dup := seen[name]; dup {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"duplicate INCLUDE column '%s'", origin)
		}
		seen[name] = struct{}{}

		col, ok := colMap[name]
		if !ok {
			return moerr.NewInvalidInputf(ctx.GetContext(),
				"INCLUDE column '%s' is not exist", origin)
		}
		// Supported INCLUDE column types are declared by the index plugin
		// (catalog.Hooks.SupportedIncludeColumnTypes()) and threaded in via
		// supportedTypes — the single source of truth, not hardcoded here.
		colType := types.T(col.Typ.Id)
		if colType.IsRune() {
			// the index stores INCLUDE values by their stored type
			return moerr.NewNotSupportedf(ctx.GetContext(),
				"INCLUDE column '%s' is a %s stored as %s, which this index does not support; "+
					"create the table with map_short_char_type off to store it as %s",
				origin, makeTypeByPlan2Type(col.Typ).DeclaredType().DescString(), colType.String(),
				makeTypeByPlan2Type(col.Typ).DeclaredType().Oid.String())
		}
		supported := false
		for _, st := range supportedTypes {
			if colType == st {
				supported = true
				break
			}
		}
		if !supported {
			names := make([]string, 0, len(supportedTypes))
			for _, st := range supportedTypes {
				names = append(names, st.String())
			}
			return moerr.NewNotSupportedf(ctx.GetContext(),
				"INCLUDE column '%s' has unsupported type %s (supported: %s)",
				origin, colType.String(), strings.Join(names, ", "))
		}
	}
	return nil
}

func getVectorIndexIncludeColumnNames(indexInfo *tree.Index) []string {
	if indexInfo == nil || indexInfo.IndexOption == nil || len(indexInfo.IndexOption.IncludeColumns) == 0 {
		return nil
	}

	names := make([]string, 0, len(indexInfo.IndexOption.IncludeColumns))
	for _, col := range indexInfo.IndexOption.IncludeColumns {
		names = append(names, col.ColName())
	}
	return names
}

func CreateIndexDef(ctx planplugin.CompilerContext, indexInfo *tree.Index,
	indexTableName, indexAlgoTableType string,
	indexParts []string, isUnique bool) (*plan.IndexDef, error) {

	// TODO: later use this function for RegularSecondaryIndex and UniqueIndex.

	indexDef := &plan.IndexDef{}

	indexDef.IndexTableName = indexTableName
	indexDef.Parts = indexParts
	indexDef.IncludedColumns = getVectorIndexIncludeColumnNames(indexInfo)

	indexDef.Unique = isUnique
	indexDef.TableExist = true
	setIndexDefVisibility(indexDef, indexInfo.IndexOption)

	// Algorithm related fields
	indexDef.IndexAlgo = indexInfo.KeyType.ToString()
	indexDef.IndexAlgoTableType = indexAlgoTableType
	if indexInfo.IndexOption != nil {
		// Copy Comment as it is
		indexDef.Comment = indexInfo.IndexOption.Comment

		// Create params JSON string and set it
		params, err := buildIndexAlgoParams(indexInfo)
		if err != nil {
			return nil, err
		}
		indexDef.IndexAlgoParams = params
	} else {
		// default indexInfo.IndexOption values
		indexDef.Comment = ""
		indexDef.IndexAlgoParams = ""
		if _, ok := indexplugin.Get(indexInfo.KeyType.ToString()); ok {
			// Plugin ParamsFromTree owns the algorithm defaults. Inline index
			// definitions may not carry an IndexOption, while plugin hooks
			// expect one, so provide an empty option without mutating the AST.
			pluginIndex := *indexInfo
			if pluginIndex.IndexOption == nil {
				pluginIndex.IndexOption = &tree.IndexOption{}
			}
			params, err := buildIndexAlgoParams(&pluginIndex)
			if err != nil {
				return nil, err
			}
			indexDef.IndexAlgoParams = params
		}

	}

	// Capture the plugin's build-time session vars (BuildSessionVars) into the
	// typed algo_params.session_vars blob so background builds (restore reindex,
	// idxcron, async create) reproduce the create-time config. Index-defining
	// knobs (kmeans_*, max_index_capacity) are NOT auto-captured here: they ride
	// flat algo_params keys written by ParamsFromTree only when explicitly set
	// in CREATE INDEX (so an unset option never pollutes algo_params).
	if ctx != nil {
		if p, ok := indexplugin.Get(catalog.ToLower(indexDef.IndexAlgo)); ok {
			if names := p.Catalog().BuildSessionVars(); len(names) > 0 {
				sv, err := compileplugin.CaptureVars(ctx.ResolveVariable, names)
				if err != nil {
					return nil, err
				}
				if len(sv) > 0 {
					flat := map[string]string{}
					if indexDef.IndexAlgoParams != "" {
						if flat, err = catalog.IndexParamsStringToMap(indexDef.IndexAlgoParams); err != nil {
							return nil, err
						}
					}
					if indexDef.IndexAlgoParams, err = catalog.IndexParamsMapToJsonStringWithSessionVars(flat, sv); err != nil {
						return nil, err
					}
				}
			}
		}
	}

	nameCount := make(map[string]int)
	if indexInfo.Name == "" {
		firstPart := indexInfo.KeyParts[0].ColName.ColName()
		nameCount[firstPart]++
		count := nameCount[firstPart]
		indexName := firstPart
		if count > 1 {
			indexName = firstPart + "_" + strconv.Itoa(count)
		}
		indexDef.IndexName = indexName
	} else {
		indexDef.IndexName = indexInfo.Name
	}

	return indexDef, nil
}

// referencingFkNames resolves a bounded, deterministic (constraint, child
// table) pair for the dedicated user errors on an FK-referenced parent: the
// first non-self child in TableDef.RefChildTbls, resolved by id, and the first
// foreign key on it whose ForeignTbl matches the parent id. It reads the same
// metadata the rejection gates rely on (HasFkSelfReferOnly guarantees a
// non-self child exists whenever this is called), so the lookup is bounded to
// one resolve that the gate already depended on. A resolve error is propagated
// and never swallowed; an unresolved child or metadata without a matching FK
// yields empty names — the caller still fails closed with the typed error.
func referencingFkNames(ctx CompilerContext, parentTableDef *TableDef) (constraint string, childTable string, err error) {
	for _, childID := range parentTableDef.RefChildTbls {
		if childID == 0 || childID == parentTableDef.TblId {
			continue
		}
		_, childDef, resolveErr := ctx.ResolveById(childID, nil)
		if resolveErr != nil {
			return "", "", resolveErr
		}
		if childDef == nil {
			return "", "", nil
		}
		for _, fk := range childDef.Fkeys {
			if fk.ForeignTbl == parentTableDef.TblId {
				return fk.Name, childDef.Name, nil
			}
		}
		return "", "", nil
	}
	return "", "", nil
}

func buildTruncateTable(stmt *tree.TruncateTable, ctx CompilerContext) (*Plan, error) {
	truncateTable := &plan.TruncateTable{}

	truncateTable.Database = string(stmt.Name.SchemaName)
	if truncateTable.Database == "" {
		truncateTable.Database = ctx.DefaultDatabase()
	}
	truncateTable.Table = string(stmt.Name.ObjectName)
	obj, tableDef, err := ctx.Resolve(truncateTable.Database, truncateTable.Table, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), truncateTable.Database, truncateTable.Table)
	} else {
		if err := validateTableIndexDefinitions(tableDef); err != nil {
			return nil, err
		}
		if tableDef.TableType == catalog.SystemSourceRel {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not truncate source '%v' ", truncateTable.Table)
		}

		// TRUNCATE has historically been a silent no-op for generic read-only
		// external tables. A read-only file mapping (CSV/JSONLINE/Parquet) has no
		// truncate semantics — the table does not own the stage's files — so fail
		// closed with an explicit not-supported error (issue #31920). MongoDB
		// mappings keep their explicit read-only DML contract; writable and
		// envelope-backed mappings keep their own contracts; other generic
		// mappings keep the existing behavior.
		if tableDef.TableType == catalog.SystemExternalRel {
			isMongoDB, err := IsMongoDBTableDef(ctx.GetContext(), tableDef)
			if err != nil {
				return nil, err
			}
			if isMongoDB {
				return nil, moerr.NewInvalidInput(ctx.GetContext(), "cannot insert/update/delete from external table")
			}
			isIceberg, err := IsIcebergTableDef(ctx.GetContext(), tableDef)
			if err != nil {
				return nil, err
			}
			if isIceberg {
				return nil, moerr.NewNotSupportedf(ctx.GetContext(), "truncate Iceberg table mapping '%v'", truncateTable.Table)
			}
			if _, ok := GetWriteFilePattern(getExternParamFromTableDef(tableDef)); ok {
				return nil, RejectTruncateWritableFileExternal(ctx.GetContext(), truncateTable.Table)
			}
			if err := RejectFileExternalTruncate(ctx.GetContext(), tableDef, truncateTable.Table); err != nil {
				return nil, err
			}
		}

		if len(tableDef.RefChildTbls) > 0 {
			// if all children tables are self reference, we can drop the table
			if !HasFkSelfReferOnly(tableDef) {
				constraint, _, err := referencingFkNames(ctx, tableDef)
				if err != nil {
					return nil, err
				}
				return nil, moerr.NewTruncateIllegalFk(ctx.GetContext(), constraint)
			}
		}

		if err := rejectMaterializedViewAlter(tableDef); err != nil {
			return nil, err
		}
		if tableDef.ViewSql != nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), truncateTable.Database, truncateTable.Table)
		}
		if IsPropertyGraph(tableDef) {
			return nil, propertyGraphNotTable(ctx.GetContext(), truncateTable.Database, truncateTable.Table)
		}

		truncateTable.TableId = tableDef.TblId
		if tableDef.Fkeys != nil {
			for _, fk := range tableDef.Fkeys {
				// A self-referencing foreign key uses table ID 0 as the durable
				// marker for "this table". Its metadata is recreated together with
				// the table and there is no external parent relation to refresh.
				if fk.ForeignTbl == 0 {
					continue
				}
				truncateTable.ForeignTbl = append(truncateTable.ForeignTbl, fk.ForeignTbl)
			}
		}

		truncateTable.ClusterTable = &plan.ClusterTable{
			IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
		}

		// non-sys account can not truncate the cluster table
		accountId, err := ctx.GetAccountId()
		if err != nil {
			return nil, err
		}
		if truncateTable.GetClusterTable().GetIsClusterTable() && accountId != catalog.System_Account {
			return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can truncate the cluster table")
		}

		if obj.PubInfo != nil {
			return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not truncate table '%v' which is published by other account", truncateTable.Table)
		}

		truncateTable.IndexTableNames = make([]string, 0)
		if tableDef.Indexes != nil {
			for _, indexdef := range tableDef.Indexes {
				if !indexdef.TableExist {
					continue
				}
				if catalog.IsRegularIndexAlgo(indexdef.IndexAlgo) ||
					catalog.IsMasterIndexAlgo(indexdef.IndexAlgo) ||
					catalog.IsFullTextIndexAlgo(indexdef.IndexAlgo) {
					truncateTable.IndexTableNames = append(truncateTable.IndexTableNames, indexdef.IndexTableName)
				} else if p, ok := indexplugin.Get(indexdef.IndexAlgo); ok {
					// Vector indexes delegate to the plugin's catalog
					// hook. HNSW/CAGRA/IVF-PQ truncate all hidden
					// tables; IVF-FLAT preserves metadata + centroids
					// (k-means model) and only drops entries.
					if p.Catalog().ShouldTruncateHiddenTable(indexdef.IndexAlgoTableType) {
						truncateTable.IndexTableNames = append(truncateTable.IndexTableNames, indexdef.IndexTableName)
					}
				}
			}
		}
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_TRUNCATE_TABLE,
				Definition: &plan.DataDefinition_TruncateTable{
					TruncateTable: truncateTable,
				},
			},
		},
	}, nil
}

func buildDropTable(stmt *tree.DropTable, ctx CompilerContext) (*Plan, error) {
	if len(stmt.Names) == 1 {
		dropTable, err := buildDropTableSingle(stmt.IfExists, stmt.Temporary, stmt.Names[0], ctx)
		if err != nil {
			return nil, err
		}
		return &Plan{
			Plan: &plan.Plan_Ddl{
				Ddl: &plan.DataDefinition{
					DdlType: plan.DataDefinition_DROP_TABLE,
					Definition: &plan.DataDefinition_DropTable{
						DropTable: dropTable,
					},
				},
			},
		}, nil
	}

	dropTable := &plan.DropTable{
		IfExists: stmt.IfExists,
		Tables:   make([]*plan.DropTable, 0, len(stmt.Names)),
	}
	for _, name := range stmt.Names {
		entry, err := buildDropTableSingle(stmt.IfExists, stmt.Temporary, name, ctx)
		if err != nil {
			return nil, err
		}
		dropTable.Tables = append(dropTable.Tables, entry)
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_TABLE,
				Definition: &plan.DataDefinition_DropTable{
					DropTable: dropTable,
				},
			},
		},
	}, nil
}

func buildDropTableSingle(ifExists bool, temporary bool, name *tree.TableName, ctx CompilerContext) (*plan.DropTable, error) {
	dropTable := &plan.DropTable{
		IfExists: ifExists,
	}

	dropTable.Database = string(name.SchemaName)
	// If the database name is empty, attempt to get default database name
	if dropTable.Database == "" {
		dropTable.Database = ctx.DefaultDatabase()
	}
	// If the final database name is still empty, return an error
	if dropTable.Database == "" {
		return nil, moerr.NewNoDB(ctx.GetContext())
	}

	dropTable.Table = string(name.ObjectName)

	var obj *plan.ObjectRef
	var tableDef *plan.TableDef
	var err error
	if resolver, ok := ctx.(interface {
		ResolveForDrop(string, string) (*plan.ObjectRef, *plan.TableDef, error)
	}); ok {
		obj, tableDef, err = resolver.ResolveForDrop(dropTable.Database, dropTable.Table)
	} else {
		obj, tableDef, err = ctx.Resolve(dropTable.Database, dropTable.Table, nil, nil)
	}
	if err != nil {
		return nil, err
	}

	// DROP TEMPORARY TABLE must never fall through to a same-named permanent
	// table. Resolve prefers a session temporary table when one exists, so a
	// non-temporary result means that the requested temporary table is absent.
	if tableDef == nil || (temporary && !tableDef.IsTemporary) {
		if !dropTable.IfExists {
			return nil, moerr.NewErrDropNonExistsTable(ctx.GetContext(), dropTable.Database, dropTable.Table)
		}
		return dropTable, nil
	}
	if IsMaterializedViewStateTableDef(tableDef) && !defines.IsInternalExecutor(ctx.GetContext()) {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "materialized view internal state must be dropped with its materialized view")
	}
	if err := validateTableIndexDefinitions(tableDef); err != nil {
		return nil, err
	}
	if obj.PubInfo != nil {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not drop subscription table %s", dropTable.Table)
	}

	enabled, err := IsForeignKeyChecksEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if enabled && len(tableDef.RefChildTbls) > 0 {
		// if all children tables are self reference, we can drop the table
		if !HasFkSelfReferOnly(tableDef) {
			constraint, childTable, err := referencingFkNames(ctx, tableDef)
			if err != nil {
				return nil, err
			}
			return nil, moerr.NewFkCannotDropParent(ctx.GetContext(), dropTable.Table, constraint, childTable)
		}
	}

	isView := (tableDef.ViewSql != nil)
	dropTable.IsView = isView
	if isView {
		if !dropTable.IfExists {
			// drop table v0, v0 is view
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), dropTable.Database, dropTable.Table)
		}
		// drop table if exists v0, v0 is view
		dropTable.Table = ""
		dropTable.TableDef = nil
		return dropTable, nil
	}

	// A graph is dropped with DROP PROPERTY GRAPH.
	if IsPropertyGraph(tableDef) {
		if !dropTable.IfExists {
			return nil, propertyGraphNotTable(ctx.GetContext(), dropTable.Database, dropTable.Table)
		}
		dropTable.Table = ""
		dropTable.TableDef = nil
		return dropTable, nil
	}

	// Can not use drop table to drop sequence.
	if tableDef.TableType == catalog.SystemSequenceRel {
		if !dropTable.IfExists {
			return nil, moerr.NewInternalError(ctx.GetContext(), "Should use 'drop sequence' to drop a sequence")
		}
		// If exists, don't drop anything.
		dropTable.Table = ""
		dropTable.TableDef = nil
		return dropTable, nil
	}

	dropTable.ClusterTable = &plan.ClusterTable{
		IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
	}

	// non-sys account can not drop the cluster table
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if dropTable.GetClusterTable().GetIsClusterTable() && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can drop the cluster table")
	}

	ignore := false
	val := ctx.GetContext().Value(defines.IgnoreForeignKey{})
	if val != nil {
		ignore = val.(bool)
	}

	dropTable.TableId = tableDef.TblId
	if tableDef.Fkeys != nil && !ignore {
		for _, fk := range tableDef.Fkeys {
			if fk.ForeignTbl == 0 {
				continue
			}
			dropTable.ForeignTbl = append(dropTable.ForeignTbl, fk.ForeignTbl)
		}
	}

	// collect child tables that needs remove fk relationships
	// with the table
	if tableDef.RefChildTbls != nil && !ignore {
		for _, childTbl := range tableDef.RefChildTbls {
			if childTbl == 0 {
				continue
			}
			dropTable.FkChildTblsReferToMe = append(dropTable.FkChildTblsReferToMe, childTbl)
		}
	}

	dropTable.IndexTableNames = dropIndexTableNames(tableDef)
	dropTable.TableDef = tableDef
	if !tableDef.IsTemporary {
		dropTable.UpdateFkSqls = []string{getSqlForDeleteTable(dropTable.Database, dropTable.Table)}
	}
	return dropTable, nil
}

func dropIndexTableNames(def *TableDef) []string {
	var names []string
	for _, index := range def.Indexes {
		if index.TableExist {
			names = append(names, index.IndexTableName)
		}
	}
	return names
}

func buildDropView(stmt *tree.DropView, ctx CompilerContext) (*Plan, error) {
	dropTable := &plan.DropTable{
		IfExists: stmt.IfExists,
	}
	if len(stmt.Names) != 1 {
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "drop multiple (%d) view", len(stmt.Names))
	}

	dropTable.Database = string(stmt.Names[0].SchemaName)

	// If the database name is empty, attempt to get default database name
	if dropTable.Database == "" {
		dropTable.Database = ctx.DefaultDatabase()
	}
	// If the final database name is still empty, return an error
	if dropTable.Database == "" {
		return nil, moerr.NewNoDB(ctx.GetContext())
	}

	dropTable.Table = string(stmt.Names[0].ObjectName)

	obj, tableDef, err := ctx.Resolve(dropTable.Database, dropTable.Table, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		if !dropTable.IfExists {
			return nil, moerr.NewBadView(ctx.GetContext(), dropTable.Database, dropTable.Table)
		}
	} else {
		if stmt.Materialized {
			if !IsMaterializedViewTableDef(tableDef) {
				return nil, moerr.NewBadView(ctx.GetContext(), dropTable.Database, dropTable.Table)
			}
			if err := validateTableIndexDefinitions(tableDef); err != nil {
				return nil, err
			}
			dropTable.TableId = tableDef.TblId
			dropTable.IndexTableNames = dropIndexTableNames(tableDef)
		} else if tableDef.ViewSql == nil {
			if !dropTable.IfExists {
				return nil, moerr.NewBadView(ctx.GetContext(), dropTable.Database, dropTable.Table)
			}
			// DROP VIEW IF EXISTS must not target a same-named base table.
			// An empty table name is the established DropTable executor no-op.
			dropTable.Table = ""
		}
		if tableDef.ViewSql != nil && obj.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot drop view in subscription database")
		}
	}
	dropTable.IsView = true
	dropTable.TableDef = tableDef

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_TABLE,
				Definition: &plan.DataDefinition_DropTable{
					DropTable: dropTable,
				},
			},
		},
	}, nil
}

func buildCreateDatabase(stmt *tree.CreateDatabase, ctx CompilerContext) (*Plan, error) {
	for _, option := range stmt.CreateOptions {
		switch opt := option.(type) {
		case *tree.CreateOptionCharset:
			if _, ok := charsetForName(opt.Charset); !ok {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "unsupported character set '%s'", opt.Charset)
			}
		case *tree.CreateOptionCollate:
			if _, ok := collationForName(opt.Collate); !ok {
				return nil, unsupportedCollationError(ctx.GetContext(), opt.Collate)
			}
		}
	}
	if err := validateIdentifier(ctx.GetContext(), string(stmt.Name)); err != nil {
		return nil, err
	}

	createDB := &plan.CreateDatabase{
		IfNotExists: stmt.IfNotExists,
		Database:    string(stmt.Name),
	}

	if stmt.SubscriptionOption != nil {
		accName := string(stmt.SubscriptionOption.From)
		pubName := string(stmt.SubscriptionOption.Publication)
		subName := string(stmt.Name)
		if err := ctx.CheckSubscriptionValid(subName, accName, pubName); err != nil {
			return nil, err
		}
		createDB.SubscriptionOption = &plan.SubscriptionOption{
			From:        string(stmt.SubscriptionOption.From),
			Publication: string(stmt.SubscriptionOption.Publication),
		}
	}
	createDB.Sql = stmt.Sql
	if !DatabaseDefaultsSystemDatabase(createDB.Database) && createDB.SubscriptionOption == nil {
		if DatabaseDefaultsEnabled(ctx.GetProcess().GetService()) {
			fallback, err := databaseServerCollation(ctx)
			if err != nil {
				return nil, err
			}
			createDB.Defaults, err = NormalizeDatabaseDefaults(ctx.GetContext(), stmt.CreateOptions, fallback)
			if err != nil {
				return nil, err
			}
		} else if len(stmt.CreateOptions) > 0 {
			return nil, RequireDatabaseDefaults(ctx.GetContext(), ctx.GetProcess().GetService())
		}
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_DATABASE,
				Definition: &plan.DataDefinition_CreateDatabase{
					CreateDatabase: createDB,
				},
			},
		},
	}, nil
}

func buildDropDatabase(stmt *tree.DropDatabase, ctx CompilerContext) (*Plan, error) {
	dropDB := &plan.DropDatabase{
		IfExists: stmt.IfExists,
		Database: string(stmt.Name),
	}
	if ctx.DatabaseExists(string(stmt.Name), nil) {
		databaseId, err := ctx.GetDatabaseId(string(stmt.Name), nil)
		if err != nil {
			return nil, err
		}
		dropDB.DatabaseId = databaseId

		// check foreign keys exists or not
		enabled, err := IsForeignKeyChecksEnabled(ctx)
		if err != nil {
			return nil, err
		}
		if enabled {
			dropDB.CheckFKSql = getSqlForCheckHasDBRefersTo(dropDB.Database)
		}
	}

	dropDB.UpdateFkSql = getSqlForDeleteDB(dropDB.Database)

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_DATABASE,
				Definition: &plan.DataDefinition_DropDatabase{
					DropDatabase: dropDB,
				},
			},
		},
	}, nil
}

// In MySQL, the CREATE INDEX syntax can only create one index instance at a time
func buildCreateIndex(stmt *tree.CreateIndex, ctx CompilerContext) (*Plan, error) {
	if hasFunctionalKey(stmt.KeyParts) {
		if stmt.IndexCat != tree.INDEX_CATEGORY_NONE {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "unique or special functional indexes")
		}
		index := &tree.Index{Name: string(stmt.Name), KeyParts: stmt.KeyParts, IndexOption: stmt.IndexOption}
		if stmt.IndexOption != nil {
			index.KeyType = stmt.IndexOption.IType
		}
		return buildAlterTable(&tree.AlterTable{Table: stmt.Table, Options: tree.AlterTableOptions{&tree.AlterOptionAdd{Def: index}}}, ctx)
	}
	if err := validateIdentifier(ctx.GetContext(), string(stmt.Name)); err != nil {
		return nil, err
	}
	createIndex := &plan.CreateIndex{}
	if len(stmt.Table.SchemaName) == 0 {
		createIndex.Database = ctx.DefaultDatabase()
	} else {
		createIndex.Database = string(stmt.Table.SchemaName)
	}
	// check table
	tableName := string(stmt.Table.ObjectName)
	obj, tableDef, err := ctx.Resolve(createIndex.Database, tableName, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), createIndex.Database, tableName)
	}
	if err := validateTableIndexDefinitions(tableDef); err != nil {
		return nil, err
	}
	if err := rejectVersionedIndexMutation(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	}
	if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	}
	if obj.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create index in subscription database")
	}
	if err := checkSchemaEvolvedCreateIndexStmt(ctx.GetContext(), tableDef, stmt); err != nil {
		return nil, err
	}
	// check index
	indexName := string(stmt.Name)
	if _, found := resolveIndexName(tableDef.Indexes, indexName); found {
		return nil, moerr.NewDuplicateKey(ctx.GetContext(), indexName)
	}
	// build index
	var ftIdx *tree.FullTextIndex
	var uIdx *tree.UniqueIndex
	var sIdx *tree.Index
	switch stmt.IndexCat {
	case tree.INDEX_CATEGORY_UNIQUE:
		uIdx = &tree.UniqueIndex{
			Name: indexName,
			// Parser-consistent typed construction: ALTER's own AST
			// records only whether an explicit USING index type was
			// present on a unique index, not which one. Serialize the
			// same shape so the delegable default form roundtrips.
			Empty:       stmt.IndexOption.IType == tree.INDEX_TYPE_INVALID,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
		}
	case tree.INDEX_CATEGORY_NONE:
		sIdx = &tree.Index{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
			KeyType:     stmt.IndexOption.IType,
		}
	case tree.INDEX_CATEGORY_FULLTEXT:
		ftIdx = &tree.FullTextIndex{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
		}
	case tree.INDEX_CATEGORY_FULLTEXT2:
		// CREATE FULLTEXT2 INDEX — the distinct WAND positional engine; routed to
		// the fulltext2 plugin by buildFullTextIndexTable via IsV2.
		ftIdx = &tree.FullTextIndex{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
			IsV2:        true,
		}
	case tree.INDEX_CATEGORY_SPATIAL:
		keyType := tree.INDEX_TYPE_RTREE
		if stmt.IndexOption != nil && stmt.IndexOption.IType != tree.INDEX_TYPE_INVALID {
			if stmt.IndexOption.IType != tree.INDEX_TYPE_RTREE {
				return nil, moerr.NewNotSupported(ctx.GetContext(), "SPATIAL INDEX only supports USING RTREE")
			}
			keyType = stmt.IndexOption.IType
		}
		sIdx = &tree.Index{
			Name:        indexName,
			KeyParts:    stmt.KeyParts,
			IndexOption: stmt.IndexOption,
			KeyType:     keyType,
		}
	default:
		return nil, moerr.NewNotSupportedf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
	}
	// Partitioned tables: the dedicated CREATE INDEX executor publishes each
	// physical partition child only and never the logical parent, so SHOW
	// INDEX, SHOW CREATE TABLE and index hints — all resolved from the
	// logical table id — cannot observe the index even though the statement
	// succeeds (issue #32211). MySQL defines CREATE INDEX ON t (...) as
	// ALTER TABLE t ADD INDEX (...), so plan the qualified ordinary and
	// unique forms through the ALTER route: its executor publishes the
	// logical parent and re-runs the same ADD INDEX on every partition child
	// child inside one transaction. Eligibility is bounded to the forms whose typed
	// AST survives the executor's RawSQL serialize → reparse → per-child
	// re-serialize loop losslessly: the default and explicit-BTREE ordinary and
	// unique forms, keeping quoted identifiers and the
	// serializable KEY_BLOCK_SIZE/comment/visibility options intact. Every
	// other family — the vector/plugin and other explicit index algos,
	// non-BTREE USING unique indexes, functional, fulltext and spatial forms —
	// keeps its dedicated CREATE INDEX planning path and original errors.
	if tableDef.Partition != nil || features.IsPartitioned(tableDef.FeatureFlag) {
		switch stmt.IndexCat {
		case tree.INDEX_CATEGORY_UNIQUE:
			if (stmt.IndexOption.IType == tree.INDEX_TYPE_INVALID ||
				stmt.IndexOption.IType == tree.INDEX_TYPE_BTREE) &&
				indexOptionDelegable(stmt.IndexOption) {
				return buildAlterTable(&tree.AlterTable{
					Table: stmt.Table,
					Options: tree.AlterTableOptions{&tree.AlterOptionAdd{Def: &tree.UniqueIndex{
						// Build the delegable form exactly as ALTER's own
						// parser carries it: Empty records that no USING
						// index type was declared, and the option survives
						// only when something renders (KEY_BLOCK_SIZE,
						// comment, visibility) — keeping the per-partition
						// RawSQL reparse/rewrite loop lossless and
						// byte-idempotent.
						KeyParts:    stmt.KeyParts,
						Name:        indexName,
						Empty:       true,
						IndexOption: alterNativeIndexOption(stmt.IndexOption),
					}}},
				}, ctx)
			}
		case tree.INDEX_CATEGORY_NONE:
			if (sIdx.KeyType == tree.INDEX_TYPE_INVALID || sIdx.KeyType == tree.INDEX_TYPE_BTREE) &&
				indexOptionDelegable(stmt.IndexOption) {
				return buildAlterTable(&tree.AlterTable{
					Table: stmt.Table,
					Options: tree.AlterTableOptions{&tree.AlterOptionAdd{Def: &tree.Index{
						// Same typed data as the parsed CREATE INDEX AST;
						// the raw option is normalized to the shape ALTER's
						// own parser produces (nil when nothing renders) so
						// the per-partition RawSQL reparse/rewrite loop
						// stays lossless and byte-idempotent.
						Name:        indexName,
						KeyParts:    stmt.KeyParts,
						KeyType:     sIdx.KeyType,
						IndexOption: alterNativeIndexOption(stmt.IndexOption),
					}}},
				}, ctx)
			}
		}
	}
	colMap := make(map[string]*ColDef)
	for _, col := range tableDef.Cols {
		colMap[col.Name] = col
	}

	// Check whether the composite primary key column is included
	if tableDef.Pkey != nil && tableDef.Pkey.CompPkeyCol != nil {
		colMap[tableDef.Pkey.CompPkeyCol.Name] = tableDef.Pkey.CompPkeyCol
	}

	// index.TableDef.Defs store info of index need to be modified
	// index.IndexTables store index table need to be created
	oriPriKeyName := getTablePriKeyName(tableDef.Pkey)
	createIndex.OriginTablePrimaryKey = oriPriKeyName

	indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
	if uIdx != nil {
		if err := buildUniqueIndexTable(indexInfo, []*tree.UniqueIndex{uIdx}, colMap, oriPriKeyName, ctx); err != nil {
			return nil, err
		}
		createIndex.TableExist = true
	}
	if ftIdx != nil {
		if err := buildFullTextIndexTable(indexInfo, []*tree.FullTextIndex{ftIdx}, colMap, tableDef.Indexes, oriPriKeyName, ctx); err != nil {
			return nil, err
		}
		createIndex.TableExist = true
	}
	if sIdx != nil {
		if err := buildSecondaryIndexDef(indexInfo, []*tree.Index{sIdx}, colMap, tableDef.Indexes, oriPriKeyName, ctx); err != nil {
			return nil, err
		}
		createIndex.TableExist = true
	}
	if err := CheckSchemaEvolvedAddIndexAllowed(ctx.GetContext(), tableDef, indexInfo.TableDef.Indexes); err != nil {
		return nil, err
	}
	finalTableDef := *tableDef
	finalTableDef.Indexes = slices.Concat(tableDef.Indexes, indexInfo.TableDef.Indexes)
	if err := validateAutoIncrementKeys(ctx.GetContext(), &finalTableDef, autoIncrementTailColumns(tableDef)); err != nil {
		return nil, err
	}
	createIndex.Index = indexInfo
	createIndex.Table = tableName
	createIndex.TableDef = tableDef

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_INDEX,
				Definition: &plan.DataDefinition_CreateIndex{
					CreateIndex: createIndex,
				},
			},
		},
	}, nil
}

// indexOptionDelegable reports whether an index's parsed options can ride
// the partitioned CREATE INDEX → ALTER ADD INDEX delegation losslessly.
// KEY_BLOCK_SIZE, comment and visibility serialize through the established
// IndexOption formatter and reparse through the index_option grammar. Every
// other field — the parser name, the engine attributes, and the vector and
// fulltext parameters the CREATE INDEX grammar also accepts — either has no
// serialized form or would not reparse as this ALTER option list, so indexes
// carrying them keep the dedicated CREATE INDEX planning path.
func indexOptionDelegable(option *tree.IndexOption) bool {
	if option == nil {
		return true
	}
	return option.ParserName == "" &&
		option.EngineAttribute == "" &&
		option.SecondaryEngineAttribute == "" &&
		option.AlgoParamList == 0 &&
		option.AlgoParamVectorOpType == "" &&
		option.AlgoParamM == 0 &&
		option.HnswEfConstruction == 0 &&
		option.HnswEfSearch == 0 &&
		option.BitsPerCode == 0 &&
		!option.Async &&
		!option.ForceSync &&
		!option.Merge &&
		!option.AutoUpdate &&
		option.Day == 0 &&
		option.Hour == 0 &&
		option.Second == 0 &&
		option.IntermediateGraphDegree == 0 &&
		option.GraphDegree == 0 &&
		option.Quantization == "" &&
		option.DistributionMode == "" &&
		option.ITopkSize == 0 &&
		option.KmeansTrainPercent == 0 &&
		option.KmeansMaxIteration == 0 &&
		option.MaxIndexCapacity == 0 &&
		option.MaxBadRecords == 0 &&
		!option.MaxBadRecordsSet &&
		option.MaxPostingsCapacity == 0 &&
		!option.PositionFree &&
		!option.PositionFreeSet &&
		option.QuantizerTrainLimit == 0 &&
		len(option.IncludeColumns) == 0 &&
		len(option.TokenFilters) == 0
}

// alterNativeIndexOption returns the option exactly as ALTER's own parser
// would carry it: the CREATE INDEX grammar always materializes a non-nil
// option with defaults, while ALTER's grammar yields nil for an empty
// option list. Serializing that shape keeps the delegated RawSQL
// byte-idempotent across the per-partition reparse/rewrite loop. It is
// called only after indexOptionDelegable bounded every other field to
// zero, so "empty" reduces to the three whitelisted serializable slots;
// the global formatter contract for other option families stays untouched.
func alterNativeIndexOption(option *tree.IndexOption) *tree.IndexOption {
	if option == nil ||
		(option.KeyBlockSize == 0 &&
			option.Comment == "" &&
			option.Visible == tree.VISIBLE_TYPE_INVALID) {
		return nil
	}
	return option
}

// preserveEvolvedCloneLayout retains A1-Keep lineage for cloned/restored
// schema-evolved tables: SchemaEvolved feature bit, column Seqnums, and
// source physical column order (so hidden PK columns keep their exact
// position and Seqnum alongside newly appended tail columns).
func preserveEvolvedCloneLayout(ctx context.Context, dstDef, srcDef *TableDef, srcTableName string) error {
	if dstDef == nil || srcDef == nil || !features.IsSchemaEvolved(srcDef.FeatureFlag) {
		return nil
	}
	if features.IsPartitioned(srcDef.FeatureFlag) || srcDef.Partition != nil {
		if srcTableName == "" {
			srcTableName = srcDef.Name
		}
		quoted := "`" + strings.ReplaceAll(srcTableName, "`", "``") + "`"
		return moerr.NewNotSupportedf(
			ctx,
			"cloning or partitioning schema-evolved partitioned table %q in v1 (run ALTER TABLE %s ALGORITHM=COPY first)",
			srcTableName, quoted,
		)
	}
	dstByName := make(map[string]*ColDef, len(dstDef.Cols))
	var dstRowID *ColDef
	dstNonRowIDCount := 0
	for _, col := range dstDef.Cols {
		if col.Name == catalog.Row_ID {
			dstRowID = col
			continue
		}
		dstByName[strings.ToLower(col.Name)] = col
		dstNonRowIDCount++
	}
	ordered := make([]*ColDef, 0, len(dstDef.Cols))
	matched := make(map[string]struct{}, dstNonRowIDCount)
	for _, srcCol := range srcDef.Cols {
		if srcCol.Name == catalog.Row_ID {
			continue
		}
		key := strings.ToLower(srcCol.Name)
		dstCol, ok := dstByName[key]
		if !ok {
			return moerr.NewInternalErrorf(ctx, "cloned evolved table %q missing source column %q", dstDef.Name, srcCol.Name)
		}
		dstCol.Seqnum = srcCol.Seqnum
		ordered = append(ordered, dstCol)
		matched[key] = struct{}{}
	}
	if len(matched) != dstNonRowIDCount {
		return moerr.NewInternalErrorf(ctx, "cloned evolved table %q column count mismatch with source %q", dstDef.Name, srcDef.Name)
	}
	if dstRowID != nil {
		ordered = append(ordered, dstRowID)
	}
	dstDef.Cols = ordered
	dstDef.Name2ColIndex = make(map[string]int32, len(ordered))
	for i, col := range ordered {
		dstDef.Name2ColIndex[col.Name] = int32(i)
	}
	if dstDef.Pkey != nil && dstDef.Pkey.CompPkeyCol != nil &&
		srcDef.Pkey != nil && srcDef.Pkey.CompPkeyCol != nil {
		dstDef.Pkey.CompPkeyCol.Seqnum = srcDef.Pkey.CompPkeyCol.Seqnum
	}
	dstDef.FeatureFlag |= features.SchemaEvolved
	return nil
}

// CheckSchemaEvolvedAddIndexAllowed enforces the v1 post-evolution index
// whitelist across both CREATE INDEX and in-place ALTER TABLE ADD INDEX:
// only Default/BTREE secondary indexes and UNIQUE (default/BTREE) indexes are
// permitted without a COPY rewrite. RTREE, MASTER, FULLTEXT/FULLTEXT2, and
// vector indexes are explicitly rejected.
func CheckSchemaEvolvedAddIndexAllowed(ctx context.Context, tableDef *TableDef, indexes []*IndexDef) error {
	if tableDef == nil || !features.IsSchemaEvolved(tableDef.FeatureFlag) {
		return nil
	}
	for _, idx := range indexes {
		if idx == nil || isSchemaEvolvedAllowedIndexDef(idx) {
			continue
		}
		algo := idx.IndexAlgo
		if algo == "" {
			algo = "unknown"
		}
		return moerr.NewNotSupportedf(
			ctx,
			"adding %s index %q on schema-evolved table %q; only default/BTREE and UNIQUE indexes are supported in v1 (run ALTER TABLE %s ALGORITHM=COPY first)",
			algo, idx.IndexName, tableDef.Name, tableDef.Name,
		)
	}
	return nil
}

func isSchemaEvolvedAllowedIndexDef(idx *IndexDef) bool {
	// Do NOT reuse catalog.IsRegularIndexAlgo: it includes RTREE.
	algo := catalog.ToLower(strings.TrimSpace(idx.IndexAlgo))
	return algo == "" || algo == catalog.MoIndexBTreeAlgo.ToString()
}

func isSchemaEvolvedAllowedIndexType(indexType tree.IndexType) bool {
	return indexType == tree.INDEX_TYPE_INVALID || indexType == tree.INDEX_TYPE_BTREE
}

func schemaEvolvedAddIndexNotSupported(ctx context.Context, algo, indexName, tableName string) error {
	if algo == "" {
		algo = "unknown"
	}
	if indexName == "" {
		return moerr.NewNotSupportedf(
			ctx,
			"adding %s index on schema-evolved table %q; only default/BTREE and UNIQUE indexes are supported in v1 (run ALTER TABLE %s ALGORITHM=COPY first)",
			algo, tableName, tableName,
		)
	}
	return moerr.NewNotSupportedf(
		ctx,
		"adding %s index %q on schema-evolved table %q; only default/BTREE and UNIQUE indexes are supported in v1 (run ALTER TABLE %s ALGORITHM=COPY first)",
		algo, indexName, tableName, tableName,
	)
}

// checkSchemaEvolvedCreateIndexStmt enforces the v1 post-evolution index
// whitelist on the raw CREATE INDEX AST before downstream builders discard
// explicit USING algorithms (e.g. CREATE UNIQUE INDEX ... USING MASTER/HASH).
func checkSchemaEvolvedCreateIndexStmt(ctx context.Context, tableDef *TableDef, stmt *tree.CreateIndex) error {
	if tableDef == nil || stmt == nil || !features.IsSchemaEvolved(tableDef.FeatureFlag) {
		return nil
	}
	indexName := string(stmt.Name)
	switch stmt.IndexCat {
	case tree.INDEX_CATEGORY_NONE, tree.INDEX_CATEGORY_UNIQUE:
		if stmt.IndexOption != nil && !isSchemaEvolvedAllowedIndexType(stmt.IndexOption.IType) {
			return schemaEvolvedAddIndexNotSupported(ctx, stmt.IndexOption.IType.ToString(), indexName, tableDef.Name)
		}
		return nil
	case tree.INDEX_CATEGORY_SPATIAL:
		return schemaEvolvedAddIndexNotSupported(ctx, catalog.MoIndexRTreeAlgo.ToString(), indexName, tableDef.Name)
	case tree.INDEX_CATEGORY_FULLTEXT:
		return schemaEvolvedAddIndexNotSupported(ctx, catalog.MOIndexFullTextAlgo.ToString(), indexName, tableDef.Name)
	case tree.INDEX_CATEGORY_FULLTEXT2:
		return schemaEvolvedAddIndexNotSupported(ctx, "fulltext2", indexName, tableDef.Name)
	default:
		return schemaEvolvedAddIndexNotSupported(ctx, "unsupported", indexName, tableDef.Name)
	}
}

func hasExplicitAlterAlgorithmCopy(options []tree.AlterTableOption) bool {
	explicit := plan.AlterTable_DEFAULT
	for _, opt := range options {
		if alg, ok := opt.(*tree.AlterOptionAlgorithm); ok && alg != nil {
			if resolved := resolveAlgorithmHint(alg.Type); resolved != plan.AlterTable_DEFAULT {
				explicit = resolved
			}
		}
	}
	return explicit == plan.AlterTable_COPY
}

// checkSchemaEvolvedAlterAddIndexes enforces the v1 index whitelist on every
// ADD INDEX / UNIQUE / FULLTEXT clause of an ALTER TABLE statement BEFORE
// algorithm selection (closing multi-action COPY bypasses while preserving
// functional indexes and explicit ALGORITHM=COPY). Because the MySQL parser
// preserves prefix/suffix USING and TYPE algorithms on Index.KeyType,
// Index.TrailingKeyType, and UniqueIndex.KeyType without mutating IndexOption,
// every clause is checked directly from its own AST without re-scanning raw
// session SQL or changing non-evolved table behavior.
func checkSchemaEvolvedAlterAddIndexes(ctx CompilerContext, tableDef *TableDef, options []tree.AlterTableOption) error {
	if tableDef == nil || !features.IsSchemaEvolved(tableDef.FeatureFlag) || hasExplicitAlterAlgorithmCopy(options) {
		return nil
	}
	for _, opt := range options {
		add, ok := opt.(*tree.AlterOptionAdd)
		if !ok || add == nil {
			continue
		}
		switch def := add.Def.(type) {
		case *tree.FullTextIndex:
			algo := catalog.MOIndexFullTextAlgo.ToString()
			if def.IsV2 {
				algo = "fulltext2"
			}
			return schemaEvolvedAddIndexNotSupported(ctx.GetContext(), algo, def.Name, tableDef.Name)
		case *tree.Index:
			if !isSchemaEvolvedAllowedIndexType(def.KeyType) {
				return schemaEvolvedAddIndexNotSupported(ctx.GetContext(), def.KeyType.ToString(), def.Name, tableDef.Name)
			}
			if !isSchemaEvolvedAllowedIndexType(def.TrailingKeyType) {
				return schemaEvolvedAddIndexNotSupported(ctx.GetContext(), def.TrailingKeyType.ToString(), def.Name, tableDef.Name)
			}
			if def.IndexOption != nil && !isSchemaEvolvedAllowedIndexType(def.IndexOption.IType) {
				return schemaEvolvedAddIndexNotSupported(ctx.GetContext(), def.IndexOption.IType.ToString(), def.Name, tableDef.Name)
			}
		case *tree.UniqueIndex:
			if !isSchemaEvolvedAllowedIndexType(def.KeyType) {
				return schemaEvolvedAddIndexNotSupported(ctx.GetContext(), def.KeyType.ToString(), def.GetIndexName(), tableDef.Name)
			}
			if def.IndexOption != nil && !isSchemaEvolvedAllowedIndexType(def.IndexOption.IType) {
				return schemaEvolvedAddIndexNotSupported(ctx.GetContext(), def.IndexOption.IType.ToString(), def.GetIndexName(), tableDef.Name)
			}
			if !def.Empty && def.KeyType == tree.INDEX_TYPE_INVALID && (def.IndexOption == nil || def.IndexOption.IType == tree.INDEX_TYPE_INVALID) {
				// Defensive fail-closed guard if a caller constructs a synthetic
				// UniqueIndex AST marking a non-empty algorithm without KeyType/IType.
				return schemaEvolvedAddIndexNotSupported(ctx.GetContext(), "non-btree", def.GetIndexName(), tableDef.Name)
			}
		}
	}
	return nil
}

func checkCreateIndexTableType(ctx context.Context, tableDef *TableDef) error {
	if IsPropertyGraph(tableDef) {
		return propertyGraphNotTable(ctx, tableDef.DbName, tableDef.Name)
	}
	if tableDef.TableType == catalog.SystemExternalRel {
		isIceberg, err := IsIcebergTableDef(ctx, tableDef)
		if err != nil {
			return err
		}
		if isIceberg {
			return moerr.NewInvalidInput(ctx, "cannot create index on Iceberg table mapping")
		}
		return moerr.NewInvalidInput(ctx, "cannot create index on external table")
	}
	return nil
}

// Native Unicode UNIQUE tables use a versioned physical-key domain. Existing
// index mutation paths still build legacy index metadata and cannot safely
// extend or remove that domain, so fail closed until their complete migration
// and backfill contract is implemented.
func rejectVersionedIndexMutation(ctx context.Context, tableDef *TableDef) error {
	if tableDef != nil && tableDef.KeyFormat == collation.KeyFormatV1 {
		return moerr.NewNotSupported(ctx,
			"index mutation on native Unicode unique tables is not supported yet")
	}
	return nil
}

func rejectExternalTableInlineIndexes(ctx context.Context, stmt *tree.CreateTable) error {
	for _, item := range stmt.Defs {
		switch def := item.(type) {
		case *tree.ColumnTableDef:
			for _, attr := range def.Attributes {
				switch attr.(type) {
				case *tree.AttributePrimaryKey, *tree.AttributeKey, *tree.AttributeUnique, *tree.AttributeUniqueKey:
					return moerr.NewInvalidInput(ctx, "cannot create index on external table")
				}
			}
		case *tree.PrimaryKeyIndex, *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex:
			return moerr.NewInvalidInput(ctx, "cannot create index on external table")
		}
	}
	return nil
}

func rejectMongoDBExternalTableOnUpdate(ctx context.Context, stmt *tree.CreateTable) error {
	for _, item := range stmt.Defs {
		column, ok := item.(*tree.ColumnTableDef)
		if !ok {
			continue
		}
		for _, attribute := range column.Attributes {
			if _, ok := attribute.(*tree.AttributeOnUpdate); ok {
				return moerr.NewNotSupportedf(ctx,
					"MongoDB external table column '%s' does not support ON UPDATE",
					column.Name.ColNameOrigin())
			}
		}
	}
	return nil
}

// foreignKeyBoundIndexRebind is one child foreign key whose recorded
// parent-key index is being dropped and whose binding must move to another
// surviving key.
type foreignKeyBoundIndexRebind struct {
	childDatabase  string
	childTable     string
	constraintName string
	newIndexName   string
}

// foreignKeyRecordedIndexCovered confirms the identity of an existing
// recorded PRIMARY/UNIQUE binding. Historical prefix parts are retained here;
// selecting a different binding always uses full-part eligibility. A bare name
// match proves nothing: a fake physical primary or recreated index on unrelated
// columns must not be mistaken for the recorded key.
func foreignKeyRecordedIndexCovered(parentTableDef *TableDef, name string, referredColumns []string) bool {
	if parentTableDef == nil || name == "" || len(referredColumns) == 0 {
		return false
	}
	if name == "PRIMARY" {
		return parentTableDef.Pkey != nil &&
			parentTableDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName &&
			foreignKeyReferencedColumnsMatch(parentTableDef.Pkey.Names, referredColumns)
	}
	for _, index := range parentTableDef.Indexes {
		if index.IndexName == name && index.Unique &&
			foreignKeyReferencedColumnsMatch(index.Parts, referredColumns) {
			return true
		}
	}
	return false
}

// resolveForeignKeyBoundIndexDrops applies MySQL 8.0's equivalent-key
// transition: dropping the PRIMARY/UNIQUE key recorded by a child foreign key
// is allowed when another key covering the same columns survives the
// statement, and every affected binding moves to that key, which persists
// through GetSqlForUpdateFkReferencedIndex in the same DDL transaction.
// Legacy foreign keys written before ReferencedIndexName existed cannot prove
// which of several compatible keys was historically selected, so they keep the
// original protection: the drop is rejected instead of guessed. When no
// covering key survives, the original 1553 rejection is returned.
// parentTableDef provides the authoritative columns, children, and primary
// key; droppedIndexName/droppedColumns describe the key being dropped and
// survivingDef must already exclude every key the statement removes.
// droppedEligible reports whether the dropped key is itself an eligible
// PRIMARY/UNIQUE candidate; legacy bindings are only protected against
// eligible drops, mirroring the baseline executor-side checker.
func resolveForeignKeyBoundIndexDrops(
	ctx CompilerContext,
	parentTableDef *TableDef,
	droppedIndexName string,
	droppedColumns []string,
	droppedEligible bool,
	survivingDef *TableDef,
	ignoredSelfForeignKeys map[string]struct{},
) ([]foreignKeyBoundIndexRebind, error) {
	if len(droppedColumns) == 0 || len(parentTableDef.RefChildTbls) == 0 {
		return nil, nil
	}
	rebinds := make([]foreignKeyBoundIndexRebind, 0)
	for _, childTableID := range parentTableDef.RefChildTbls {
		selfReference := childTableID == 0 || childTableID == parentTableDef.TblId
		childTableDef := parentTableDef
		childDatabase := parentTableDef.DbName
		childTable := parentTableDef.Name
		if !selfReference {
			childObjRef, resolved, resolveErr := ctx.ResolveById(childTableID, nil)
			if resolveErr != nil {
				return nil, resolveErr
			}
			if resolved == nil {
				return nil, moerr.NewInternalErrorf(ctx.GetContext(),
					"The reference foreign key table %d does not exist", childTableID)
			}
			childTableDef = resolved
			childDatabase = childObjRef.SchemaName
			childTable = childObjRef.ObjName
		}

		for _, fk := range childTableDef.Fkeys {
			if fk.ForeignTbl != parentTableDef.TblId && !(selfReference && fk.ForeignTbl == 0) {
				continue
			}
			if selfReference {
				if _, ignored := ignoredSelfForeignKeys[fk.Name]; ignored {
					continue
				}
			}

			referredColumns := make([]string, len(fk.ForeignCols))
			for i, columnID := range fk.ForeignCols {
				column := FindColumnByColId(parentTableDef.Cols, columnID)
				if column == nil {
					return nil, moerr.NewInternalErrorf(ctx.GetContext(),
						"foreign key %s references missing column id %d", fk.Name, columnID)
				}
				referredColumns[i] = column.Name
			}

			if fk.ReferencedIndexName == "" {
				// Legacy metadata: protect every compatible eligible key rather
				// than guessing which one was historically selected. Ordinary
				// secondary indexes can never back a foreign key, so dropping
				// them keeps the baseline behavior of an unrestricted drop.
				if droppedEligible && foreignKeyReferencedColumnsMatch(droppedColumns, referredColumns) {
					return nil, moerr.NewErrDropIndexNeededInForeignKey(ctx.GetContext(), droppedIndexName)
				}
				continue
			}
			if fk.ReferencedIndexName != droppedIndexName {
				if !foreignKeyRecordedIndexCovered(parentTableDef, fk.ReferencedIndexName, referredColumns) {
					// The recorded binding names a key this parent no longer
					// has: catalog binding updates applied by an earlier
					// rebind may not be visible in this resolved child yet.
					// Restore the bound-key invariant instead of silently
					// skipping, or the last covering key could be dropped.
					selected, matched := selectForeignKeyReferencedIndex(survivingDef, referredColumns)
					if !matched {
						return nil, moerr.NewErrDropIndexNeededInForeignKey(ctx.GetContext(), droppedIndexName)
					}
					rebinds = append(rebinds, foreignKeyBoundIndexRebind{
						childDatabase:  childDatabase,
						childTable:     childTable,
						constraintName: fk.Name,
						newIndexName:   selected,
					})
				}
				continue
			}

			selected, matched := selectForeignKeyReferencedIndex(survivingDef, referredColumns)
			if !matched {
				return nil, moerr.NewErrDropIndexNeededInForeignKey(ctx.GetContext(), droppedIndexName)
			}
			rebinds = append(rebinds, foreignKeyBoundIndexRebind{
				childDatabase:  childDatabase,
				childTable:     childTable,
				constraintName: fk.Name,
				newIndexName:   selected,
			})
		}
	}
	return rebinds, nil
}

// CheckDropReferencedKeyForeignKeyDependency protects the selected key using
// the current parent definition and child resolver supplied by its owner.
func CheckDropReferencedKeyForeignKeyDependency(ctx context.Context, parentTableDef *plan.TableDef, indexName string,
	ignoredSelfForeignKeys map[string]struct{}, resolve func(uint64) (*plan.TableDef, error)) error {
	var targetColumns []string
	if indexName == "PRIMARY" && parentTableDef.Pkey != nil {
		targetColumns = parentTableDef.Pkey.Names
	} else {
		for _, index := range parentTableDef.Indexes {
			if index.IndexName == indexName && index.Unique {
				targetColumns = index.Parts
				break
			}
		}
	}
	if len(targetColumns) == 0 || len(parentTableDef.RefChildTbls) == 0 {
		return nil
	}

	for _, childTableID := range parentTableDef.RefChildTbls {
		selfReference := childTableID == 0 || childTableID == parentTableDef.TblId
		childTableDef := parentTableDef
		if !selfReference {
			resolved, err := resolve(childTableID)
			if err != nil {
				return err
			}
			if resolved == nil {
				return moerr.NewInternalErrorf(ctx,
					"The reference foreign key table %d does not exist", childTableID)
			}
			childTableDef = resolved
		}

		for _, fk := range childTableDef.Fkeys {
			if fk.ForeignTbl != parentTableDef.TblId && !(selfReference && fk.ForeignTbl == 0) {
				continue
			}
			if selfReference {
				if _, ignored := ignoredSelfForeignKeys[fk.Name]; ignored {
					continue
				}
			}

			referencedIndexName := fk.ReferencedIndexName
			if referencedIndexName == "" {
				referredColumns := make([]string, len(fk.ForeignCols))
				for i, columnID := range fk.ForeignCols {
					column := FindColumnByColId(parentTableDef.Cols, columnID)
					if column == nil {
						return moerr.NewInternalErrorf(ctx,
							"foreign key %s references missing column id %d", fk.Name, columnID)
					}
					referredColumns[i] = column.Name
				}
				if foreignKeyReferencedColumnsMatch(targetColumns, referredColumns) {
					return moerr.NewErrDropIndexNeededInForeignKey(ctx, indexName)
				}
				continue
			}

			if referencedIndexName == indexName {
				return moerr.NewErrDropIndexNeededInForeignKey(ctx, indexName)
			}
		}
	}
	return nil
}

func buildDropIndex(stmt *tree.DropIndex, ctx CompilerContext) (*Plan, error) {
	dropIndex := &plan.DropIndex{}
	if len(stmt.TableName.SchemaName) == 0 {
		dropIndex.Database = ctx.DefaultDatabase()
	} else {
		dropIndex.Database = string(stmt.TableName.SchemaName)
	}

	// If the final database name is still empty, return an error
	if dropIndex.Database == "" {
		return nil, moerr.NewNoDB(ctx.GetContext())
	}

	// check table
	dropIndex.Table = string(stmt.TableName.ObjectName)
	obj, tableDef, err := ctx.Resolve(dropIndex.Database, dropIndex.Table, nil, nil)
	if err != nil {
		return nil, err
	}
	if tableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dropIndex.Database, dropIndex.Table)
	}
	if err := validateTableIndexDefinitions(tableDef); err != nil {
		return nil, err
	}
	if err := rejectVersionedIndexMutation(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	}

	if obj.PubInfo != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot drop index in subscription database")
	}

	// check index
	requestedIndexName := string(stmt.Name)
	resolvedIndexName, found := resolveIndexName(tableDef.Indexes, requestedIndexName)
	if found {
		for _, index := range tableDef.Indexes {
			if IndexNamesEqual(index.IndexName, resolvedIndexName) && functionalIndexColumn(tableDef, index) != nil {
				return buildAlterTable(&tree.AlterTable{Table: stmt.TableName, Options: tree.AlterTableOptions{
					&tree.AlterOptionDrop{Typ: tree.AlterTableDropIndex, Name: tree.Identifier(resolvedIndexName)},
				}}, ctx)
			}
		}
	}
	dropIndex.IndexName = resolvedIndexName

	if !found {
		if stmt.IfExists {
			// An empty index name represents the no-op path for DROP INDEX IF EXISTS.
			dropIndex.IndexName = ""
		} else {
			return nil, moerr.NewErrCantDropFieldOrKey(ctx.GetContext(), requestedIndexName)
		}
	} else {
		// MySQL equivalent-key transition: when the dropped key is recorded by
		// a child foreign key but another key covering the same columns
		// remains, the drop is allowed and the binding moves there. Route such
		// drops through ALTER so the rebind SQL travels in the same DDL
		// transaction, exactly as functional-index drops do below.
		survivingDef := DeepCopyTableDef(tableDef, true)
		survivingDef.Indexes = slices.DeleteFunc(survivingDef.Indexes, func(indexDef *plan.IndexDef) bool {
			return indexDef.IndexName == resolvedIndexName
		})
		var droppedColumns []string
		droppedEligible := false
		for _, indexDef := range tableDef.Indexes {
			if indexDef.IndexName == resolvedIndexName {
				droppedColumns = indexDef.Parts
				droppedEligible = indexDef.Unique
				break
			}
		}
		rebinds, resolveErr := resolveForeignKeyBoundIndexDrops(
			ctx, tableDef, resolvedIndexName, droppedColumns, droppedEligible, survivingDef, nil)
		if resolveErr != nil {
			return nil, resolveErr
		}
		if len(rebinds) > 0 {
			return buildAlterTable(&tree.AlterTable{Table: stmt.TableName, Options: tree.AlterTableOptions{
				&tree.AlterOptionDrop{Typ: tree.AlterTableDropIndex, Name: tree.Identifier(resolvedIndexName)},
			}}, ctx)
		}
		if err := validateAutoIncrementKeys(ctx.GetContext(), survivingDef, autoIncrementTailColumns(tableDef)); err != nil {
			return nil, err
		}
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_INDEX,
				Definition: &plan.DataDefinition_DropIndex{
					DropIndex: dropIndex,
				},
			},
		},
	}, nil
}

// Get tabledef(col, viewsql, properties) for alterview.
func buildAlterView(stmt *tree.AlterView, ctx CompilerContext) (*Plan, error) {
	viewName := string(stmt.Name.ObjectName)
	alterView := &plan.AlterView{
		IfExists: stmt.IfExists,
		TableDef: &plan.TableDef{
			Name: viewName,
		},
	}
	// get database name
	if len(stmt.Name.SchemaName) == 0 {
		alterView.Database = ""
	} else {
		alterView.Database = string(stmt.Name.SchemaName)
	}
	if alterView.Database == "" {
		alterView.Database = ctx.DefaultDatabase()
	}

	// step 1: check the view exists or not
	obj, oldViewDef, err := ctx.Resolve(alterView.Database, viewName, nil, nil)
	if err != nil {
		return nil, err
	}
	if oldViewDef == nil {
		if !alterView.IfExists {
			return nil, moerr.NewBadView(ctx.GetContext(),
				alterView.Database,
				viewName)
		}
	} else {
		if err := rejectMaterializedViewAlter(oldViewDef); err != nil {
			return nil, err
		}
		if obj.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter view in subscription database")
		}
		if oldViewDef.ViewSql == nil {
			return nil, moerr.NewBadView(ctx.GetContext(),
				alterView.Database,
				viewName)
		}
	}

	// step 2: generate new view def
	ctx.SetBuildingAlterView(true, alterView.Database, viewName)
	// restore
	defer func() {
		ctx.SetBuildingAlterView(false, "", "")
	}()
	tableDef, err := genViewTableDef(ctx, stmt.AsSource, stmt.ColNames, alterView.Database, viewName, "", true)
	if err != nil {
		return nil, err
	}
	if err := validatePersistedTableIdentifiers(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	}

	alterView.TableDef.Cols = tableDef.Cols
	alterView.TableDef.ViewSql = tableDef.ViewSql
	alterView.TableDef.Defs = tableDef.Defs

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_VIEW,
				Definition: &plan.DataDefinition_AlterView{
					AlterView: alterView,
				},
			},
		},
	}, nil
}

func rejectCrossDatabaseTableRename(
	ctx context.Context,
	sourceDatabase string,
	option *tree.AlterOptionTableName,
) error {
	target := option.Name.ToTableName()
	if !target.ExplicitSchema || string(target.Schema()) == sourceDatabase {
		return nil
	}

	return moerr.NewNotSupportedf(
		ctx,
		"cross-database table rename from database '%s' to '%s'",
		sourceDatabase,
		target.Schema(),
	)
}

func buildRenameTable(stmt *tree.RenameTable, ctx CompilerContext) (*Plan, error) {

	type renamedInfo struct {
		objRef   *ObjectRef
		tableDef *TableDef
	}
	alterTables := stmt.AlterTables
	renameTables := make([]*plan.AlterTable, 0)
	removed := make(map[string]bool)
	nameMapping := make(map[string]*renamedInfo)
	for _, alterTable := range alterTables {
		schemaName, tableName := string(alterTable.Table.Schema()), string(alterTable.Table.Name())
		if schemaName == "" {
			schemaName = ctx.DefaultDatabase()
		}
		srcKey := schemaName + "." + tableName
		var objRef *ObjectRef
		var tableDef *TableDef
		var err error
		if info, ok := nameMapping[srcKey]; ok {
			objRef = info.objRef
			tableDef = DeepCopyTableDef(info.tableDef, true)
			tableDef.Name = tableName
		} else if removed[srcKey] {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tableName)
		} else {
			objRef, tableDef, err = ctx.ResolveWithoutTemporaryAlias(schemaName, tableName, nil, nil)
			if err != nil {
				return nil, err
			}
		}
		if tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tableName)
		}
		if err := validateTableIndexDefinitions(tableDef); err != nil {
			return nil, err
		}
		for _, option := range alterTable.Options {
			if rename, ok := option.(*tree.AlterOptionTableName); ok {
				if err := rejectCrossDatabaseTableRename(ctx.GetContext(), schemaName, rename); err != nil {
					return nil, err
				}
			}
		}

		if tableDef.IsTemporary {
			return nil, moerr.NewNYI(ctx.GetContext(), "alter table for temporary table")
		}

		if err := rejectMaterializedViewAlter(tableDef); err != nil {
			return nil, err
		}
		if tableDef.ViewSql != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "you should use alter view statemnt for View")
		}
		if IsPropertyGraph(tableDef) {
			return nil, propertyGraphNotTable(ctx.GetContext(), schemaName, tableName)
		}
		if objRef.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot alter table in subscription database")
		}
		isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
		accountId, err := ctx.GetAccountId()
		if err != nil {
			return nil, err
		}
		if isClusterTable && accountId != catalog.System_Account {
			return nil, moerr.NewInternalError(ctx.GetContext(), "only the sys account can alter the cluster table")
		}

		alterTablePlan := &plan.AlterTable{
			Actions:        make([]*plan.AlterTable_Action, len(alterTable.Options)),
			AlgorithmType:  plan.AlterTable_INPLACE,
			Database:       schemaName,
			TableDef:       tableDef,
			IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
		}

		var updateSqls []string
		for i, option := range alterTable.Options {
			switch opt := option.(type) {
			case *tree.AlterOptionTableName:
				oldName := tableName
				newName := string(opt.Name.ToTableName().ObjectName)
				if mvdefinition.IsStateName(newName) {
					return nil, moerr.NewInvalidInput(ctx.GetContext(), "materialized view state namespace is reserved")
				}
				if err := validateIdentifier(ctx.GetContext(), newName); err != nil {
					return nil, err
				}
				dstKey := schemaName + "." + newName
				if oldName != newName {
					if _, ok := nameMapping[dstKey]; ok {
						return nil, moerr.NewTableAlreadyExists(ctx.GetContext(), newName)
					}
					if !removed[dstKey] {
						_, existDef, err := ctx.ResolveWithoutTemporaryAlias(schemaName, newName, nil, nil)
						if err != nil {
							return nil, err
						}
						if existDef != nil {
							return nil, moerr.NewTableAlreadyExists(ctx.GetContext(), newName)
						}
					}
				}
				alterTablePlan.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AlterName{
						AlterName: &plan.AlterTableName{
							OldName: oldName,
							NewName: newName,
						},
					},
				}
				updateSqls = append(updateSqls, getSqlForRenameTable(schemaName, oldName, newName)...)
				delete(nameMapping, srcKey)
				removed[srcKey] = true
				nameMapping[dstKey] = &renamedInfo{objRef: objRef, tableDef: tableDef}
				delete(removed, dstKey)

			default:
				return nil, moerr.NewNotSupportedf(ctx.GetContext(), "statement: '%v'", tree.String(stmt, dialect.MYSQL))
			}
			alterTablePlan.UpdateFkSqls = updateSqls
		}
		renameTables = append(renameTables, alterTablePlan)
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_RENAME_TABLE,
				Definition: &plan.DataDefinition_RenameTable{
					RenameTable: &plan.RenameTable{
						AlterTables: renameTables,
					},
				},
			},
		},
	}, nil
}

func formatTreeNode(opt tree.NodeFormatter) string {
	// get callsite
	ft := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	opt.Format(ft)
	return ft.String()
}

func buildAlterTableInplace(stmt *tree.AlterTable, ctx CompilerContext, tableDef *TableDef) (*Plan, error) {
	tableName := string(stmt.Table.ObjectName)
	databaseName := string(stmt.Table.SchemaName)
	if databaseName == "" {
		databaseName = ctx.DefaultDatabase()
	}

	if tableDef.IsTemporary {
		tableDef = DeepCopyTableDef(tableDef, true)
		tableDef.Name = tableName
	}

	alterTable := &plan.AlterTable{
		Actions:        make([]*plan.AlterTable_Action, len(stmt.Options)),
		AlgorithmType:  plan.AlterTable_INPLACE,
		Database:       databaseName,
		TableDef:       tableDef,
		IsClusterTable: util.TableIsClusterTable(tableDef.GetTableType()),
		RawSQL: tree.StringWithOpts(
			stmt,
			dialect.MYSQL,
			tree.WithQuoteIdentifier(),
			tree.WithSingleQuoteString(),
		),
	}
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if alterTable.IsClusterTable && accountId != catalog.System_Account {
		return nil, moerr.NewInternalError(
			ctx.GetContext(),
			"only the sys account can alter the cluster table",
		)
	}

	colMap := make(map[string]*ColDef)
	for _, col := range tableDef.Cols {
		colMap[col.Name] = col
	}
	// Check whether the composite primary key column is included
	if tableDef.Pkey != nil && tableDef.Pkey.CompPkeyCol != nil {
		colMap[tableDef.Pkey.CompPkeyCol.Name] = tableDef.Pkey.CompPkeyCol
	}
	unsupportedErrFmt := "unsupported alter option in inplace mode: %s"

	// FK data checks run after all ALTER actions. Keep the original name for
	// binding and execution, but use the final relation name for those checks.
	finalTableName := tableDef.Name
	for _, option := range stmt.Options {
		if rename, ok := option.(*tree.AlterOptionTableName); ok {
			if name := string(rename.Name.ToTableName().ObjectName); name != tableDef.Name {
				finalTableName = name
			}
		}
	}

	var detectSqls []string
	var updateSqls []string
	var renameFkSqls []string
	// Keys dropped by this statement that a child foreign key may still record
	// as its referenced index. They are resolved after the whole statement has
	// been processed so that same-statement key additions count as survivors,
	// matching MySQL's final-key-set binding transition.
	type droppedForeignKeyKey struct {
		indexName string
		columns   []string
		eligible  bool
	}
	var droppedForeignKeyKeys []droppedForeignKeyKey
	uniqueIndexInfos := make([]*tree.UniqueIndex, 0)
	secondaryIndexInfos := make([]*tree.Index, 0)
	// Planning must consume ALTER actions in statement order without mutating
	// tableDef: tableDef is also shipped to execution, where its original index
	// list drives pre-DDL locking. currentTableDef is the planner-owned evolving
	// schema used by every subsequent existence and semantic check.
	currentTableDef := DeepCopyTableDef(tableDef, true)
	allowedAutoIncrementTails := autoIncrementTailColumns(tableDef)
	if err := applyAlterTableCharsetDefault(ctx, currentTableDef, stmt.Options); err != nil {
		return nil, err
	}
	if currentTableDef.DefaultCharset != tableDef.DefaultCharset || currentTableDef.CollationVersion != tableDef.CollationVersion {
		// Default/schema replacement and index actions must share the same
		// evolving definition; otherwise replacement resurrects dropped indexes.
		alterTable.CopyTableDef = currentTableDef
	}
	currentIndexNames := make(map[string]bool, len(currentTableDef.Indexes))
	for _, indexDef := range currentTableDef.Indexes {
		currentIndexNames[indexNameKey(indexDef.IndexName)] = true
	}
	currentForeignKeyNames := make(map[string]bool, len(currentTableDef.Fkeys))
	for _, foreignKey := range currentTableDef.Fkeys {
		if foreignKey.Name != "" {
			currentForeignKeyNames[foreignKey.Name] = true
		}
	}
	droppedIndexNames := make(map[string]bool)
	droppedForeignKeyNames := make(map[string]bool)
	for i, option := range stmt.Options {
		if isIgnoredStorageTableOption(option) {
			continue
		}
		switch opt := option.(type) {
		case *tree.AlterOptionDrop:
			alterTableDrop := new(plan.AlterTableDrop)
			constraintName := string(opt.Name)
			if constraintNameAreWhiteSpaces(constraintName) {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't DROP '%s'; check that column/key exists",
					constraintName,
				)
			}
			name_not_found := true
			sequentiallyDropped := false
			switch opt.Typ {
			case tree.AlterTableDropIndex, tree.AlterTableDropKey:
				alterTableDrop.Typ = plan.AlterTableDrop_INDEX
				resolvedName, found := resolveIndexName(currentTableDef.Indexes, constraintName)
				if found {
					constraintName = resolvedName
					for _, indexDef := range currentTableDef.Indexes {
						if indexDef.IndexName == constraintName {
							droppedForeignKeyKeys = append(droppedForeignKeyKeys, droppedForeignKeyKey{
								indexName: constraintName,
								columns:   indexDef.Parts,
								eligible:  indexDef.Unique,
							})
							break
						}
					}
					name_not_found = false
				}
				if !name_not_found {
					delete(currentIndexNames, indexNameKey(constraintName))
					droppedIndexNames[indexNameKey(constraintName)] = true
					currentTableDef.Indexes = slices.DeleteFunc(currentTableDef.Indexes, func(indexDef *plan.IndexDef) bool {
						return indexDef.IndexName == constraintName
					})
				} else {
					sequentiallyDropped = droppedIndexNames[indexNameKey(constraintName)]
				}
			case tree.AlterTableDropForeignKey:
				alterTableDrop.Typ = plan.AlterTableDrop_FOREIGN_KEY
				for _, fk := range currentTableDef.Fkeys {
					if fk.Name == constraintName {
						name_not_found = false
						updateSqls = append(
							updateSqls,
							getSqlForDeleteConstraint(
								databaseName,
								tableName,
								constraintName,
							),
						)
						break
					}
				}
				if !name_not_found {
					delete(currentForeignKeyNames, constraintName)
					droppedForeignKeyNames[constraintName] = true
					currentTableDef.Fkeys = slices.DeleteFunc(currentTableDef.Fkeys, func(fk *plan.ForeignKeyDef) bool {
						return fk.Name == constraintName
					})
				} else {
					sequentiallyDropped = droppedForeignKeyNames[constraintName]
				}
			default:
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					unsupportedErrFmt,
					formatTreeNode(opt),
				)
			}
			alterTableDrop.Name = constraintName
			if name_not_found {
				if sequentiallyDropped {
					return nil, moerr.NewErrCantDropFieldOrKey(ctx.GetContext(), constraintName)
				}
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't DROP '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_Drop{
					Drop: alterTableDrop,
				},
			}

		case *tree.AlterOptionAdd:
			switch def := opt.Def.(type) {
			case *tree.ForeignKey:
				err = adjustConstraintName(ctx.GetContext(), def)
				if err != nil {
					return nil, err
				}
				if currentForeignKeyNames[def.ConstraintSymbol] {
					return nil, moerr.NewErrDuplicateKeyName(ctx.GetContext(), def.ConstraintSymbol)
				}
				currentForeignKeyNames[def.ConstraintSymbol] = true

				fkData, err := getForeignKeyData(ctx, databaseName, currentTableDef, def)
				if err != nil {
					return nil, err
				}
				// #30282: reject ON DELETE/ON UPDATE SET NULL declared over
				// NOT NULL child columns (MySQL error 1830).
				if err = checkFkSetNullColumnsRequireNullable(ctx.GetContext(), currentTableDef.Cols, fkData.Def, fkData.Cols.Cols); err != nil {
					return nil, err
				}
				if err = checkFkGeneratedColumns(ctx.GetContext(), currentTableDef.Cols, fkData.Def, fkData.Cols.Cols, true); err != nil {
					return nil, err
				}
				currentTableDef.Fkeys = append(currentTableDef.Fkeys, fkData.Def)
				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddFk{
						AddFk: &plan.AlterTableAddFk{
							DbName:    fkData.ParentDbName,
							TableName: fkData.ParentTableName,
							Cols:      fkData.Cols.Cols,
							Fkey:      fkData.Def,
						},
					},
				}
				// Declarations with checks disabled install metadata without
				// validating historical rows, just as COPY ALTER does.
				fkChecksEnabled, err := IsForeignKeyChecksEnabled(ctx)
				if err != nil {
					return nil, err
				}
				if fkData.IsSelfRefer {
					// fk self refer.
					// check columns of fk self refer are valid
					err = checkFkColsAreValid(ctx, fkData, currentTableDef)
					if err != nil {
						return nil, err
					}
					if fkChecksEnabled {
						sqls, err := genSqlsForCheckFKSelfRefer(
							ctx.GetContext(),
							databaseName,
							finalTableName,
							currentTableDef.Cols,
							[]*plan.ForeignKeyDef{fkData.Def},
						)
						if err != nil {
							return nil, err
						}
						detectSqls = append(detectSqls, sqls...)
					}
					if !slices.ContainsFunc(currentTableDef.RefChildTbls, func(tableID uint64) bool {
						return tableID == 0 || tableID == currentTableDef.TblId
					}) {
						// Keep the planner-only evolving parent/child state in sync.
						// The executor materializes this relationship after the ALTER,
						// but later actions in this statement must already observe it.
						currentTableDef.RefChildTbls = append(currentTableDef.RefChildTbls, 0)
					}
					// Self-references cannot bind the parent key until the final
					// table definition is assembled, but the catalog row must still
					// be written for INPLACE ALTER just as it is for CREATE/COPY.
					fkData.UpdateSql = getSqlForAddFkWithCatalogLayout(
						databaseName,
						currentTableDef.Name,
						fkData,
						fkData.catalogLayout,
					)
				} else {
					// get table def of parent table
					_, parentTableDef, err := ctx.Resolve(
						fkData.ParentDbName,
						fkData.ParentTableName,
						nil,
						nil,
					)
					if err != nil {
						return nil, err
					}
					if parentTableDef == nil {
						return nil, moerr.NewNoSuchTable(
							ctx.GetContext(),
							fkData.ParentDbName,
							fkData.ParentTableName,
						)
					}
					if fkChecksEnabled {
						sql, err := genSqlForCheckFKConstraints(
							ctx.GetContext(),
							fkData.Def,
							databaseName, finalTableName, tableDef.Cols,
							fkData.ParentDbName,
							fkData.ParentTableName,
							parentTableDef.Cols,
						)
						if err != nil {
							return nil, err
						}
						detectSqls = append(detectSqls, sql)
					}
				}
				updateSqls = append(updateSqls, fkData.UpdateSql)
			case *tree.UniqueIndex:
				if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
					return nil, err
				}
				if err := checkIndexKeypartSupportability(
					ctx.GetContext(),
					def.KeyParts,
				); err != nil {
					return nil, err
				}

				indexName := def.GetIndexName()
				if err := checkDuplicateConstraint(
					currentIndexNames,
					indexName,
					false,
					ctx.GetContext(),
				); err != nil {
					return nil, err
				}
				if len(indexName) == 0 {
					// set empty constraint names(index and unique index)
					setEmptyUniqueIndexName(currentIndexNames, def)
				}

				oriPriKeyName := getTablePriKeyName(tableDef.Pkey)
				indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
				if err := buildUniqueIndexTable(
					indexInfo,
					[]*tree.UniqueIndex{def},
					colMap,
					oriPriKeyName,
					ctx,
				); err != nil {
					return nil, err
				}
				if err := CheckSchemaEvolvedAddIndexAllowed(ctx.GetContext(), tableDef, indexInfo.TableDef.Indexes); err != nil {
					return nil, err
				}
				currentTableDef.Indexes = append(currentTableDef.Indexes, indexInfo.TableDef.Indexes...)

				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddIndex{
						AddIndex: &plan.AlterTableAddIndex{
							DbName:                databaseName,
							TableName:             tableName,
							OriginTablePrimaryKey: oriPriKeyName,
							IndexInfo:             indexInfo,
							IndexTableExist:       true,
						},
					},
				}
			case *tree.FullTextIndex:
				if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
					return nil, err
				}
				if err := checkIndexKeypartSupportability(
					ctx.GetContext(),
					def.KeyParts,
				); err != nil {
					return nil, err
				}

				indexName := def.Name
				if err := checkDuplicateConstraint(
					currentIndexNames,
					indexName,
					false,
					ctx.GetContext(),
				); err != nil {
					return nil, err
				}

				if len(indexName) == 0 {
					// set empty constraint names(index and unique index)
					setEmptyFullTextIndexName(currentIndexNames, def)
				}

				oriPriKeyName := getTablePriKeyName(tableDef.Pkey)
				indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
				if err := buildFullTextIndexTable(
					indexInfo,
					[]*tree.FullTextIndex{def},
					colMap,
					currentTableDef.Indexes,
					oriPriKeyName,
					ctx,
				); err != nil {
					return nil, err
				}
				if err := CheckSchemaEvolvedAddIndexAllowed(ctx.GetContext(), tableDef, indexInfo.TableDef.Indexes); err != nil {
					return nil, err
				}
				currentTableDef.Indexes = append(currentTableDef.Indexes, indexInfo.TableDef.Indexes...)

				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddIndex{
						AddIndex: &plan.AlterTableAddIndex{
							DbName:                databaseName,
							TableName:             tableName,
							OriginTablePrimaryKey: oriPriKeyName,
							IndexInfo:             indexInfo,
							IndexTableExist:       true,
						},
					},
				}
			case *tree.Index:
				if err := checkCreateIndexTableType(ctx.GetContext(), tableDef); err != nil {
					return nil, err
				}
				if err := checkIndexKeypartSupportability(
					ctx.GetContext(),
					def.KeyParts,
				); err != nil {
					return nil, err
				}

				indexName := def.Name

				if err := checkDuplicateConstraint(
					currentIndexNames,
					indexName,
					false,
					ctx.GetContext(),
				); err != nil {
					return nil, err
				}

				if len(indexName) == 0 {
					// set empty constraint names(index and unique index)
					setEmptyIndexName(currentIndexNames, def)
				}

				oriPriKeyName := getTablePriKeyName(tableDef.Pkey)

				indexInfo := &plan.CreateTable{TableDef: &TableDef{}}
				if err := buildSecondaryIndexDef(
					indexInfo,
					[]*tree.Index{def},
					colMap,
					currentTableDef.Indexes,
					oriPriKeyName,
					ctx,
				); err != nil {
					return nil, err
				}
				if err := CheckSchemaEvolvedAddIndexAllowed(ctx.GetContext(), tableDef, indexInfo.TableDef.Indexes); err != nil {
					return nil, err
				}
				currentTableDef.Indexes = append(currentTableDef.Indexes, indexInfo.TableDef.Indexes...)

				alterTable.Actions[i] = &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AddIndex{
						AddIndex: &plan.AlterTableAddIndex{
							DbName:                databaseName,
							TableName:             tableName,
							OriginTablePrimaryKey: oriPriKeyName,
							IndexInfo:             indexInfo,
							IndexTableExist:       true,
						},
					},
				}
			default:
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					unsupportedErrFmt,
					formatTreeNode(def),
				)
			}

		case *tree.AlterOptionAlterIndex:
			alterTableIndex := new(plan.AlterTableAlterIndex)
			constraintName := string(opt.Name)
			alterTableIndex.Visible = opt.Visibility == tree.VISIBLE_TYPE_VISIBLE

			resolvedName, found := resolveIndexName(currentTableDef.Indexes, constraintName)
			if !found {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't ALTER '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTableIndex.IndexName = resolvedName
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterIndex{
					AlterIndex: alterTableIndex,
				},
			}

		case *tree.AlterOptionAlterReIndex:
			alterTableReIndex := new(plan.AlterTableAlterReIndex)
			constraintName := string(opt.Name)
			// ForceSync (sync vs async rebuild) is the only build-time flag the
			// plan node carries. The shared index_option_list grammar already
			// restricts the algo (REINDEX rules cover only ivfflat/hnsw/ivfpq/
			// cagra) and validates option values (> 0); the per-index option
			// merge + reject happens at compile in Compile.ValidateReindexParams,
			// reading the options straight off the parse tree.
			alterTableReIndex.ForceSync = opt.ForceSync
			alterTableReIndex.Merge = opt.Merge

			resolvedName, found := resolveIndexName(currentTableDef.Indexes, constraintName)
			if !found {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't REINDEX '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTableReIndex.IndexName = resolvedName
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterReindex{
					AlterReindex: alterTableReIndex,
				},
			}

		case *tree.AlterOptionAlterAutoUpdate:
			alterTableAutoUpdate := new(plan.AlterTableAlterAutoUpdate)
			constraintName := string(opt.Name)

			switch opt.KeyType {
			case tree.INDEX_TYPE_IVFFLAT:
				if opt.Day < 0 {
					return nil, moerr.NewInternalErrorf(
						ctx.GetContext(),
						"day should be >= 0.",
					)
				}
				if opt.Hour < 0 || opt.Hour > 23 {
					return nil, moerr.NewInternalErrorf(
						ctx.GetContext(),
						"hour should be between 0 and 23.",
					)
				}
				alterTableAutoUpdate.AutoUpdate = opt.AutoUpdate
				alterTableAutoUpdate.Day = opt.Day
				alterTableAutoUpdate.Hour = opt.Hour
			default:
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					unsupportedErrFmt,
					opt.KeyType.ToString(),
				)
			}

			resolvedName, found := resolveIndexName(currentTableDef.Indexes, constraintName)
			if !found {
				return nil, moerr.NewInternalErrorf(
					ctx.GetContext(),
					"Can't REINDEX '%s'; check that column/key exists",
					constraintName,
				)
			}
			alterTableAutoUpdate.IndexName = resolvedName
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterAutoUpdate{
					AlterAutoUpdate: alterTableAutoUpdate,
				},
			}

		case *tree.TableOptionComment:
			if getNumOfCharacters(opt.Comment) > maxLengthOfTableComment {
				return nil, moerr.NewInvalidInputf(
					ctx.GetContext(),
					"comment for field '%s' is too long",
					alterTable.TableDef.Name,
				)
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterComment{
					AlterComment: &plan.AlterTableComment{
						NewComment: opt.Comment,
					},
				},
			}

		case *tree.AlterOptionTableName:
			oldName := tableDef.Name
			newName := string(opt.Name.ToTableName().ObjectName)
			if mvdefinition.IsStateName(newName) {
				return nil, moerr.NewInvalidInput(ctx.GetContext(), "materialized view state namespace is reserved")
			}
			if oldName == newName {
				continue
			}

			var destination *plan.TableDef
			var err error
			if tableDef.IsTemporary {
				_, destination, err = resolveTemporaryTable(ctx, databaseName, newName, nil)
			} else {
				_, destination, err = ctx.Resolve(databaseName, newName, nil, nil)
			}
			if err != nil {
				return nil, err
			}
			if destination != nil && (!tableDef.IsTemporary || destination.IsTemporary) {
				return nil, moerr.NewTableAlreadyExists(ctx.GetContext(), newName)
			}

			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterName{
					AlterName: &plan.AlterTableName{
						OldName: oldName,
						NewName: newName,
					},
				},
			}

			if !tableDef.IsTemporary {
				renameFkSqls = append(renameFkSqls, getSqlForRenameTable(databaseName, oldName, newName)...)
			}
		case *tree.TableOptionAutoIncrement:
			if !tableHasAutoIncrementColumn(tableDef) {
				return nil, moerr.NewInvalidInputf(
					ctx.GetContext(),
					"Table '%s' does not have an AUTO_INCREMENT column", tableDef.Name)
			}
			alterTable.Actions[i] = &plan.AlterTable_Action{
				Action: &plan.AlterTable_Action_AlterAutoIncrement{
					AlterAutoIncrement: &plan.AlterTableAutoIncrement{
						NewOffset: autoIncrementValueToOffset(opt.Value),
					},
				},
			}
		case *tree.AlterOptionAlgorithm:
			// algorithm hint already consumed by ResolveAlterTableAlgorithm
			alterTable.Actions[i] = nil
		case *tree.AlterOptionLock:
			// lock already validated by resolveAndValidateLock
			alterTable.Actions[i] = nil

		case *tree.TableOptionCharset:
			if opt.Convert {
				return nil, moerr.NewNotSupported(ctx.GetContext(), "character set conversion requires ALGORITHM=COPY")
			}
			continue
		case *tree.AlterOptionAlterCheck, *tree.TableOptionCollate:
			continue

		case *tree.AlterTableModifyColumnClause:
			// Recheck against the same final default used by algorithm admission
			// and column binding, not the source table's future default.
			ok, _ := isInplaceModifyColumn(tableRuneRemap(ctx, currentTableDef), opt, currentTableDef)
			if !ok {
				return nil, moerr.NewInvalidInputf(
					ctx.GetContext(),
					"failed inplace check: %s",
					formatTreeNode(opt),
				)
			}

			if alterTable.CopyTableDef == nil {
				alterTable.CopyTableDef = currentTableDef
			}

			// update new column info to copy_table_def
			_, err := updateNewColumnInTableDef(
				ctx,
				alterTable.CopyTableDef,
				FindColumn(tableDef.Cols, opt.NewColumn.Name.ColName()),
				opt.NewColumn,
				opt.Position,
			)
			if err != nil {
				return nil, err
			}
		case *tree.AlterTableChangeColumnClause:
			// A same-name CHANGE with an unchanged storage layout has the same
			// execution semantics as MODIFY, but historically took the COPY path.
			// Its defensive check must also use the final inherited domain.
			ok, _ := isInplaceChangeColumn(tableRuneRemap(ctx, currentTableDef), opt, currentTableDef)
			if !ok {
				return nil, moerr.NewInvalidInputf(
					ctx.GetContext(),
					"failed inplace check: %s",
					formatTreeNode(opt),
				)
			}

			if alterTable.CopyTableDef == nil {
				alterTable.CopyTableDef = currentTableDef
			}

			_, err := updateNewColumnInTableDef(
				ctx,
				alterTable.CopyTableDef,
				FindColumn(alterTable.CopyTableDef.Cols, opt.OldColumnName.ColName()),
				opt.NewColumn,
				opt.Position,
			)
			if err != nil {
				return nil, err
			}
		case *tree.AlterTableRenameColumnClause:
			if err := checkTableType(ctx.GetContext(), tableDef, ""); err != nil {
				return nil, err
			}

			if alterTable.CopyTableDef == nil {
				alterTable.CopyTableDef = currentTableDef
			}

			col := FindColumn(
				alterTable.CopyTableDef.Cols,
				opt.OldColumnName.ColName(),
			)
			if col == nil || col.Hidden {
				return nil, moerr.NewBadFieldError(
					ctx.GetContext(),
					opt.OldColumnName.ColNameOrigin(),
					alterTable.TableDef.Name,
				)
			}
			oldColName := col.Name
			oldColNameOrigin := col.OriginName
			newColNameOrigin := opt.NewColumnName.ColNameOrigin()

			if oldColNameOrigin == newColNameOrigin {
				continue
			}

			oldClusterBy := alterTable.CopyTableDef.ClusterBy.GetName()
			sqls, err := updateRenameColumnInTableDef(
				ctx,
				col,
				alterTable.CopyTableDef,
				opt,
			)
			if err != nil {
				return nil, err
			}
			clusterByRename, err := renameInplaceCompositeClusterByColumn(ctx.GetContext(), alterTable.CopyTableDef, oldClusterBy)
			if err != nil {
				return nil, err
			}
			if _, allowed := allowedAutoIncrementTails[oldColName]; allowed {
				delete(allowedAutoIncrementTails, oldColName)
				allowedAutoIncrementTails[opt.NewColumnName.ColName()] = struct{}{}
			}
			// Only INPLACE sends AlterTableRenameCol.checks to TN. COPY persists
			// the rewritten CHECK definitions through its temporary-table schema
			// and therefore remains compatible with protocol versions before v15.
			if err := requireCheckRenameProtocol(ctx, alterTable.CopyTableDef.Checks); err != nil {
				return nil, err
			}

			updateSqls = append(updateSqls,
				getSqlForRenameColumn(tableDef.DbName,
					alterTable.TableDef.Name,
					oldColName,
					oldColNameOrigin,
					newColNameOrigin)...)

			updateSqls = append(updateSqls, sqls...)

			alterTable.Actions = append(
				alterTable.Actions,
				&plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AlterRenameColumn{
						AlterRenameColumn: &plan.AlterRenameColumn{
							OldName:     oldColNameOrigin,
							NewName:     newColNameOrigin,
							SequenceNum: int32(col.Seqnum),
						},
					},
				},
			)
			if clusterByRename != nil {
				alterTable.Actions = append(alterTable.Actions, &plan.AlterTable_Action{
					Action: &plan.AlterTable_Action_AlterRenameColumn{AlterRenameColumn: clusterByRename},
				})
			}

		case *tree.AlterTableAlterColumnClause:
			if err := checkTableType(ctx.GetContext(), tableDef, ""); err != nil {
				return nil, err
			}
			if alterTable.CopyTableDef == nil {
				alterTable.CopyTableDef = currentTableDef
			}
			if _, err := AlterColumn(ctx, alterTable, opt, &AlterTableContext{}); err != nil {
				return nil, err
			}
			alterTable.Actions[i] = nil

		default:
			return nil, moerr.NewInvalidInputf(
				ctx.GetContext(),
				unsupportedErrFmt,
				formatTreeNode(opt),
			)
		}
	}

	for _, dropped := range droppedForeignKeyKeys {
		rebinds, dropErr := resolveForeignKeyBoundIndexDrops(
			ctx, currentTableDef, dropped.indexName, dropped.columns, dropped.eligible, currentTableDef, nil)
		if dropErr != nil {
			return nil, dropErr
		}
		for _, rebind := range rebinds {
			sql := GetSqlForUpdateFkReferencedIndex(
				rebind.childDatabase, rebind.childTable,
				rebind.constraintName, rebind.newIndexName)
			if !slices.Contains(updateSqls, sql) {
				updateSqls = append(updateSqls, sql)
			}
			// A self-referencing child persists its durable ForeignKeyDef
			// through this statement's COPY: rewrite the copy's binding too,
			// so the catalog update and the stored def commit together with
			// the same surviving key (review 5691776262).
			if alterTable.CopyTableDef != nil &&
				rebind.childDatabase == alterTable.TableDef.DbName &&
				rebind.childTable == alterTable.TableDef.Name {
				for _, fk := range alterTable.CopyTableDef.Fkeys {
					if fk.Name == rebind.constraintName {
						fk.ReferencedIndexName = rebind.newIndexName
					}
				}
			}
			// The AddFk action of this same statement is the durable payload
			// the executor materializes into the stored constraints: with no
			// CopyTableDef (INPLACE) it would otherwise keep the removed key
			// while the catalog rebinds, and on COPY it feeds the
			// replacement's added-FK collection alike. Propagate the final
			// binding into every matching same-statement action so the
			// persisted def and the catalog commit with the same survivor
			// (review 5699738215).
			for _, action := range alterTable.Actions {
				addFk := action.GetAddFk()
				if addFk == nil || addFk.Fkey == nil {
					continue
				}
				if addFk.DbName == rebind.childDatabase &&
					addFk.TableName == rebind.childTable &&
					addFk.Fkey.Name == rebind.constraintName {
					addFk.Fkey.ReferencedIndexName = rebind.newIndexName
				}
			}
		}
	}

	if alterTable.CopyTableDef != nil {
		if err := validateDefaultColumnDependencies(ctx.GetContext(), alterTable.CopyTableDef.Cols); err != nil {
			return nil, err
		}
		alterTable.Actions = append(alterTable.Actions, &plan.AlterTable_Action{
			Action: &plan.AlterTable_Action_AlterReplaceDef{
				AlterReplaceDef: &plan.AlterReplaceDef{},
			},
		})
	}

	if stmt.PartitionOption != nil {
		alterTable.AlterPartition = &plan.AlterPartitionOption{}

		switch p := stmt.PartitionOption.(type) {
		case *tree.AlterPartitionAddPartitionClause:
			alterTable.AlterPartition.AlterType = plan.AlterPartitionType_AddPartitionTables
			defs, err := constructAddedPartitionDefs(ctx, tableDef, p)
			if err != nil {
				return nil, err
			}
			alterTable.AlterPartition.PartitionDefs = defs
		case *tree.AlterPartitionDropPartitionClause:
			alterTable.AlterPartition.AlterType = plan.AlterPartitionType_DropPartitionTables
		case *tree.AlterPartitionTruncatePartitionClause:
			alterTable.AlterPartition.AlterType = plan.AlterPartitionType_TruncatePartitionTables
		case *tree.AlterPartitionRedefinePartitionClause:
			alterTable.AlterPartition.AlterType = plan.AlterPartitionType_RedefinePartitionTables
		default:
			return nil, moerr.NewNotSupportedf(
				ctx.GetContext(),
				unsupportedErrFmt,
				formatTreeNode(stmt.PartitionOption),
			)
		}
	}

	// check Constraint Name (include index/ unique)
	if err := checkConstraintNames(
		uniqueIndexInfos,
		secondaryIndexInfos,
		ctx.GetContext(),
	); err != nil {
		return nil, err
	}

	if err := validateVirtualTimestampExpansion(ctx.GetContext(), currentTableDef); err != nil {
		return nil, err
	}
	if err := validateAutoIncrementKeys(ctx.GetContext(), currentTableDef, allowedAutoIncrementTails); err != nil {
		return nil, err
	}
	alterTable.DetectSqls = detectSqls
	// Ordered ADD/DROP catalog mutations use the original identity. Rename
	// their surviving rows and incoming references only after all mutations.
	alterTable.UpdateFkSqls = append(updateSqls, renameFkSqls...)
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_TABLE,
				Definition: &plan.DataDefinition_AlterTable{
					AlterTable: alterTable,
				},
			},
		},
	}, nil
}

func buildLockTables(stmt *tree.LockTableStmt, ctx CompilerContext) (*Plan, error) {
	lockTables := make([]*plan.TableLockInfo, 0, len(stmt.TableLocks))
	uniqueTableName := make(map[string]bool)

	// Check table locks
	for _, tableLock := range stmt.TableLocks {
		tb := tableLock.Table

		// get table name
		tblName := string(tb.ObjectName)

		// get database name
		var schemaName string
		if len(tb.SchemaName) == 0 {
			schemaName = ctx.DefaultDatabase()
		} else {
			schemaName = string(tb.SchemaName)
		}

		// check table whether exist
		obj, tableDef, err := ctx.Resolve(schemaName, tblName, nil, nil)
		if err != nil {
			return nil, err
		}
		if tableDef == nil {
			return nil, moerr.NewNoSuchTable(ctx.GetContext(), schemaName, tblName)
		}
		if IsPropertyGraph(tableDef) {
			return nil, propertyGraphNotTable(ctx.GetContext(), schemaName, tblName)
		}

		if obj.PubInfo != nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "cannot lock table in subscription database")
		}

		// check the stmt whether locks the same table
		if _, ok := uniqueTableName[tblName]; ok {
			return nil, moerr.NewInvalidInputf(ctx.GetContext(), "Not unique table %s", tblName)
		}

		uniqueTableName[tblName] = true

		tableLockInfo := &plan.TableLockInfo{
			LockType: plan.TableLockType(tableLock.LockType),
			TableDef: tableDef,
		}
		lockTables = append(lockTables, tableLockInfo)
	}

	LockTables := &plan.LockTables{
		TableLocks: lockTables,
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_LOCK_TABLES,
				Definition: &plan.DataDefinition_LockTables{
					LockTables: LockTables,
				},
			},
		},
	}, nil
}

func buildUnLockTables(stmt *tree.UnLockTableStmt, ctx CompilerContext) (*Plan, error) {
	unLockTables := &plan.UnLockTables{}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_UNLOCK_TABLES,
				Definition: &plan.DataDefinition_UnlockTables{
					UnlockTables: unLockTables,
				},
			},
		},
	}, nil
}

type FkData struct {
	// fk reference to itself
	IsSelfRefer bool
	// the database that the fk refers to
	ParentDbName string
	// the table that the fk refers to
	ParentTableName string
	// the columns in foreign key
	Cols *plan.FkColName
	// the columns referred
	ColsReferred *plan.FkColName
	// fk definition
	Def *plan.ForeignKeyDef
	// the column typs in foreign key
	ColTyps map[int]*plan.Type
	// update foreign keys relations
	UpdateSql string
	// forward reference
	ForwardRefer bool
	// catalogLayout records whether the tenant has committed all FK metadata
	// columns. During an asynchronous same-version offset upgrade, legacy SQL
	// remains valid against both the old and partially upgraded table layouts.
	catalogLayout foreignKeyCatalogLayout
	// preserveHistoricalPrefix is set only for an already authored layout
	// being physically reconstructed. New bindings must use full key parts.
	preserveHistoricalPrefix bool
}

// getForeignKeyData prepares the foreign key data.
// for fk refer except the self refer, it is same as the previous one.
// but for fk self refer, it is different in not checking fk self refer instantly.
// because it is not ready. It should be checked after the pk,uk has been ready.
func getForeignKeyData(ctx CompilerContext, dbName string, tableDef *TableDef, def *tree.ForeignKey) (*FkData, error) {
	// Foreign keys are not yet supported in conjunction with partitioning.
	// Partitioning is a dual identity: the authored CREATE records the
	// logical features.Partitioned flag on this definition before the FK
	// pass, and a resolved relation fills TableDef.Partition and FeatureFlag
	// from independent engine state — the engine dispatches the combined
	// partition relation on that flag (disttae/cache/types.go
	// IsPartitionTable), not on the pointer. Only the logical Partitioned
	// bit is structural here; other FeatureFlag bits are not partitioning.
	// tableDef is the planner-owned final child definition: ALTER routes
	// pass the resolved relation for the direct and COPY-based paths alike,
	// and CREATE arrives with the flag authored but partition defs not laid
	// out yet.
	if tableDef.Partition != nil || features.IsPartitioned(tableDef.FeatureFlag) {
		return nil, moerr.NewErrForeignKeyOnPartitioned(ctx.GetContext())
	}
	refer := def.Refer
	catalogLayout, err := resolveForeignKeyCatalogLayout(ctx)
	if err != nil {
		return nil, err
	}
	fkData := FkData{
		Def: &plan.ForeignKeyDef{
			Name:           def.ConstraintSymbol,
			Cols:           make([]uint64, len(def.KeyParts)),
			OnDelete:       getRefAction(refer.OnDelete),
			OnUpdate:       getRefAction(refer.OnUpdate),
			ForeignCols:    make([]uint64, len(refer.KeyParts)),
			OnDeleteOrigin: foreignKeyActionOrigin(refer.OnDelete),
			OnUpdateOrigin: foreignKeyActionOrigin(refer.OnUpdate),
		},
		catalogLayout: catalogLayout,
	}

	// get fk columns of create table
	fkData.Cols = &plan.FkColName{
		Cols: make([]string, len(def.KeyParts)),
	}
	fkData.ColTyps = make(map[int]*plan.Type)
	name2ColDef := make(map[string]*ColDef)
	for _, colDef := range tableDef.Cols {
		name2ColDef[colDef.Name] = colDef
	}
	gctx := ctx.GetContext()
	fkData.preserveHistoricalPrefix = trustedForeignKeyLayoutRebuild(gctx)
	// SET NULL writes the child key directly. Check before resolving the
	// parent, including when foreign_key_checks=0 defers binding.
	// Physical reconstruction can carry an already existing layout.
	authored := ddlReplayForTable(gctx, tableDef.Name) == nil && !trustedForeignKeyLayoutRebuild(gctx)
	validateGenerated := fkHasSetNullAction(fkData.Def) && authored
	localColumns := make(map[string]struct{}, len(def.KeyParts))
	// get the column (id,name,type) from tableDef for the foreign key
	for i, keyPart := range def.KeyParts {
		colName := keyPart.ColName.ColName()
		if colDef, has := name2ColDef[colName]; has {
			// Multiple FK slots mapping to one child column cannot both be
			// maintained by a cascading update of distinct parent columns.
			// Reject newly authored duplicate identities before resolving the
			// parent (including FOREIGN_KEY_CHECKS=0 / forward references).
			// Trusted physical replay preserves existing historical layouts.
			if authored {
				if _, duplicate := localColumns[colDef.Name]; duplicate {
					return nil, moerr.NewErrDupFieldName(gctx, keyPart.ColName.ColNameOrigin())
				}
				localColumns[colDef.Name] = struct{}{}
			}
			if validateGenerated && colDef.GeneratedCol != nil {
				return nil, moerr.NewErrWrongFkOptionForGeneratedColumn(gctx, "SET NULL")
			}
			// column id from tableDef
			fkData.Def.Cols[i] = colDef.ColId
			// column name from tableDef
			fkData.Cols.Cols[i] = colDef.Name
			// column type from tableDef
			fkData.ColTyps[i] = &colDef.Typ
		} else {
			return nil, moerr.NewBadFieldErrorf(ctx.GetContext(), "internal error: column '%v' no exists in the creating table '%v'", keyPart.ColName.ColNameOrigin(), tableDef.Name)
		}
	}

	fkData.ColsReferred = &plan.FkColName{
		Cols: make([]string, len(refer.KeyParts)),
	}
	for i, part := range refer.KeyParts {
		fkData.ColsReferred.Cols[i] = part.ColName.ColName()
	}

	// Restore the specific binding only for a retained, planner-owned
	// schema. Expression replay alone (including ordinary CREATE LIKE) does
	// not authorize a newly selected historical prefix key.
	if replay := ddlReplayForTable(gctx, tableDef.Name); replay != nil && replay.retainForeignKeyLayout {
		if existing := retainedReplayForeignKey(replay.target, fkData.Def.Name, fkData.Cols.Cols); existing != nil {
			fkData.preserveHistoricalPrefix = true
			fkData.Def.ReferencedIndexName = existing.ReferencedIndexName
		}
	}

	// get foreign table & their columns
	parentTableName := string(refer.TableName.ObjectName)
	parentDbName := string(refer.TableName.SchemaName)
	if parentDbName == "" {
		parentDbName = ctx.DefaultDatabase()
	}

	if IsFkBannedDatabase(parentDbName) {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "can not refer foreign keys in %s", parentDbName)
	}

	// foreign key reference to itself
	if IsFkSelfRefer(parentDbName, parentTableName, dbName, tableDef.Name) {
		// should be handled later for fk self reference
		// PK and unique key may not be processed now
		// check fk columns can not reference to themselves
		// In self refer, the parent table is the table itself
		parentColumnsMap := make(map[string]int8)
		for _, part := range refer.KeyParts {
			parentColumnsMap[part.ColName.ColName()] = 0
		}
		for _, name := range fkData.Cols.Cols {
			if _, ok := parentColumnsMap[name]; ok {
				return nil, moerr.NewInternalErrorf(ctx.GetContext(), "foreign key %s can not reference to itself", name)
			}
		}
		// for fk self refer. column id may be not ready.
		fkData.IsSelfRefer = true
		fkData.ParentDbName = parentDbName
		fkData.ParentTableName = parentTableName
		fkData.Def.ForeignTbl = 0
		return &fkData, nil
	}

	fkData.ParentDbName = parentDbName
	fkData.ParentTableName = parentTableName

	_, parentTableDef, err := ctx.Resolve(parentDbName, parentTableName, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := validateTableIndexDefinitions(parentTableDef); err != nil {
		return nil, err
	}
	if parentTableDef == nil {
		enabled, err := IsForeignKeyChecksEnabled(ctx)
		if err != nil {
			return nil, err
		}
		if !enabled {
			fkData.ForwardRefer = true
			// There is no parent key to bind yet, but the catalog row is the
			// durable record that lets the later parent CREATE reconcile this
			// forward reference. Its referenced_index_name is backfilled then.
			fkData.UpdateSql = getSqlForAddFkWithCatalogLayout(dbName, tableDef.Name, &fkData, fkData.catalogLayout)
			return &fkData, nil
		}
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), ctx.DefaultDatabase(), parentTableName)
	}

	if parentTableDef.IsTemporary {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "add foreign key for temporary table")
	}

	// A resolved partitioned parent is the same structurally unsupported
	// combination as a partitioned child: deferring this to execution would
	// surface a recovered not-implemented panic instead of a SQL error.
	// Partitioning is a dual identity (see the entry guard), so the resolved
	// Partition pointer and the logical features.Partitioned flag both
	// reject. The check is independent of foreign_key_checks=0; once the
	// parent is resolved the combination is rejected.
	if parentTableDef.Partition != nil || features.IsPartitioned(parentTableDef.FeatureFlag) {
		return nil, moerr.NewErrForeignKeyOnPartitioned(ctx.GetContext())
	}

	fkData.Def.ForeignTbl = parentTableDef.TblId

	// separate the rest of the logic in previous version
	// into an independent function checkFkColsAreValid
	// for reusing it in fk self refer that checks the
	// columns in fk definition are valid or not.
	if err := checkFkColsAreValid(ctx, &fkData, parentTableDef); err != nil {
		return nil, err
	}
	fkData.UpdateSql = getSqlForAddFkWithCatalogLayout(dbName, tableDef.Name, &fkData, fkData.catalogLayout)

	return &fkData, nil
}

// retainedReplayForeignKey matches the planner-owned constraint being replayed
// by name and ordered child-column identity. Unrelated new declarations do not
// inherit the compatibility exception from the table's expression replay.
func retainedReplayForeignKey(target *TableDef, name string, columns []string) *plan.ForeignKeyDef {
	if target == nil || name == "" || len(columns) == 0 {
		return nil
	}
	for _, existing := range target.Fkeys {
		if existing == nil || !strings.EqualFold(existing.Name, name) || len(existing.Cols) != len(columns) {
			continue
		}
		match := true
		for i, id := range existing.Cols {
			col := FindColumnByColId(target.Cols, id)
			if col == nil || !strings.EqualFold(col.Name, columns[i]) {
				match = false
				break
			}
		}
		if match {
			return existing
		}
	}
	return nil
}

func foreignKeyActionOrigin(option tree.ReferenceOptionType) plan.ForeignKeyDef_RefActionOrigin {
	if option == tree.REFERENCE_OPTION_INVALID {
		return plan.ForeignKeyDef_ACTION_ORIGIN_DEFAULT
	}
	return plan.ForeignKeyDef_ACTION_ORIGIN_EXPLICIT
}

type foreignKeyReferencedKey struct {
	name    string
	columns []string
}

// selectForeignKeyReferencedIndex applies the one binding contract shared by
// FK creation and by DDL lifecycle checks. A reference may use an ordered
// leading prefix of a PRIMARY/UNIQUE key. PRIMARY wins ties; otherwise the
// lexicographically first named UNIQUE key wins.
func selectForeignKeyReferencedIndex(parentTableDef *TableDef, referredColumns []string, preferred ...string) (string, bool) {
	return selectForeignKeyReferencedIndexWithPolicy(parentTableDef, referredColumns, false, preferred...)
}

// An ordered leading set of columns is not the same thing as an index on
// only the first N characters/bytes of a referenced column. Only the parts
// used by the FK must be full-length; unrelated trailing parts do not
// disqualify an otherwise eligible leading key.
func foreignKeyFullReferencedParts(index *IndexDef, referredColumns []string) bool {
	if !foreignKeyReferencedColumnsMatch(index.Parts, referredColumns) {
		return false
	}
	prefixes, err := catalog.IndexPrefixLengthsFromParamsWithError(index.IndexAlgoParams)
	if err != nil {
		return false
	}
	for _, column := range referredColumns {
		if prefixes[column] > 0 {
			return false
		}
	}
	return true
}

func selectForeignKeyReferencedIndexWithPolicy(parentTableDef *TableDef, referredColumns []string, preserveHistoricalPrefix bool, preferred ...string) (string, bool) {
	keys := make([]foreignKeyReferencedKey, 0, len(parentTableDef.Indexes)+1)
	if parentTableDef.Pkey != nil {
		keys = append(keys, foreignKeyReferencedKey{name: "PRIMARY", columns: parentTableDef.Pkey.Names})
	}
	for _, index := range parentTableDef.Indexes {
		if index.Unique && (preserveHistoricalPrefix || foreignKeyFullReferencedParts(index, referredColumns)) {
			keys = append(keys, foreignKeyReferencedKey{name: index.IndexName, columns: index.Parts})
		}
	}
	sort.SliceStable(keys, func(i, j int) bool {
		if keys[i].name == "PRIMARY" || keys[j].name == "PRIMARY" {
			return keys[i].name == "PRIMARY"
		}
		return keys[i].name < keys[j].name
	})

	for _, key := range keys {
		if len(preferred) > 0 && key.name != preferred[0] {
			continue
		}
		if foreignKeyReferencedColumnsMatch(key.columns, referredColumns) {
			return key.name, true
		}
	}
	return "", false
}

// ForeignKeyReferencedIndexMatches validates an explicitly retained key without
// selecting a different compatible key during physical table reconstruction.
func ForeignKeyReferencedIndexMatches(parent *plan.TableDef, columns []uint64, name string) bool {
	if parent == nil || name == "" || len(columns) == 0 {
		return false
	}
	names := make([]string, len(columns))
	for i, id := range columns {
		col := FindColumnByColId(parent.Cols, id)
		if col == nil {
			return false
		}
		names[i] = col.Name
	}
	// This checks a named historical key on physical reconstruction, not
	// eligibility for selecting a new binding.
	_, matched := selectForeignKeyReferencedIndexWithPolicy(parent, names, true, name)
	return matched
}

// HealedForeignKeyReferencedIndex validates an explicitly retained binding and
// repairs a stale one: the equivalent-key transition moves the catalog binding
// while a child's stored ForeignKeyDef keeps the removed key name until the
// table is re-materialized. When the recorded name is gone but another
// covering PRIMARY/UNIQUE key survives, the survivor's name is returned with
// changed=true so callers heal the persisted binding instead of failing the
// table recreation.
func HealedForeignKeyReferencedIndex(parent *plan.TableDef, columns []uint64, name string) (string, bool, bool) {
	if parent == nil || name == "" || len(columns) == 0 {
		return name, false, false
	}
	names := make([]string, len(columns))
	for i, id := range columns {
		col := FindColumnByColId(parent.Cols, id)
		if col == nil {
			return name, false, false
		}
		names[i] = col.Name
	}
	if _, matched := selectForeignKeyReferencedIndexWithPolicy(parent, names, true, name); matched {
		return name, false, true
	}
	healed, matched := selectForeignKeyReferencedIndex(parent, names)
	return healed, name != healed && matched, matched
}

func foreignKeyReferencedColumnsMatch(keyColumns, referredColumns []string) bool {
	if len(keyColumns) < len(referredColumns) {
		return false
	}
	for i, column := range referredColumns {
		if keyColumns[i] != column {
			return false
		}
	}
	return true
}

/*
checkFkColsAreValid check foreign key columns is valid or not, then it saves them.
the columns referred by the foreign key in the children table must appear in the unique keys or primary key
in the parent table.

For instance:
create table f1 (a int ,b int, c int ,d int ,e int,

	primary key(a,b),  unique key(c,d), unique key (e))

The referenced columns must be a leading prefix of one PRIMARY or UNIQUE key,
in the same order. With PRIMARY KEY(a, b), both (a) and (a, b) are valid, but
(b) and (b, a) are not.

When more than one key has the same prefix, PRIMARY is selected first;
otherwise the lexicographically first named UNIQUE key is selected. Persisting
this selected name makes information_schema.REFERENTIAL_CONSTRAINTS deterministic.
*/
func checkFkColsAreValid(ctx CompilerContext, fkData *FkData, parentTableDef *TableDef) error {
	return checkForeignKeyColumns(ctx.GetContext(), fkData, parentTableDef)
}

func fkHasSetNullAction(fk *plan.ForeignKeyDef) bool {
	return fk != nil &&
		(fk.OnDelete == plan.ForeignKeyDef_SET_NULL || fk.OnUpdate == plan.ForeignKeyDef_SET_NULL)
}

// checkFkSetNullColumnsRequireNullable enforces MySQL error 1830
// (ER_FK_COLUMN_NOT_NULL): a foreign key declared with an ON DELETE or
// ON UPDATE SET NULL action must not name a NOT NULL child column, because the
// action could never write NULL into it at runtime. MySQL rejects the
// definition at CREATE TABLE and ALTER TABLE ADD [CONSTRAINT] time; without
// the check, the invalid ON DELETE action silently keeps the old child value
// (leaving an orphan) and the ON UPDATE action fails only when the parent
// row is updated, far away from the DDL that created the trap.
//
// The caller must hand over the final column list. Primary-key implied NOT
// NULL is applied only after the whole CREATE TABLE column pass, so a
// validation running mid-loop would miss it.
func checkFkSetNullColumnsRequireNullable(gctx context.Context, tableCols []*plan.ColDef, fkDef *plan.ForeignKeyDef, fkColNames []string) error {
	if !fkHasSetNullAction(fkDef) {
		return nil
	}
	name2Col := make(map[string]*plan.ColDef, len(tableCols))
	for _, col := range tableCols {
		name2Col[col.Name] = col
	}
	for _, colName := range fkColNames {
		col, ok := name2Col[strings.ToLower(colName)]
		if !ok || col == nil {
			// The accurate "column does not exist" error is raised elsewhere.
			continue
		}
		// fkColumnNotNullable documents the predicate origin (explicit NOT
		// NULL attribute, primary-key implication and catalog-loaded flag).
		if fkColumnNotNullable(col) {
			name := col.Name
			if col.OriginName != "" {
				name = col.OriginName
			}
			return moerr.NewErrFkColumnNotNull(gctx, name, fkDef.Name)
		}
	}
	return nil
}

// fkColumnNotNullable is the shared nullability predicate used by the FK
// SET NULL validation: Default.NullAbility is the authoritative flag (it
// carries both the explicit NOT NULL attribute and the primary-key implied
// NOT NULL), while NotNull/Typ.NotNullable cover catalog-loaded definitions
// whose Default slot may be unset.
func fkColumnNotNullable(col *plan.ColDef) bool {
	notNull := col.NotNull || col.Typ.NotNullable
	if col.Default != nil {
		notNull = notNull || !col.Default.NullAbility
	}
	return notNull
}

// checkAlterSurvivingFkSetNull rejects an ALTER that makes a surviving SET NULL
// foreign key's child column newly generated (#33668) or NOT NULL (#30282).
// Existing layouts and constraints dropped by the same statement are exempt.
//
// Pre-ALTER attributes are compared by ColId identity, never by column
// name: CHANGE/RENAME preserve a column's ColId, while a name can be reused
// by a different physical column inside one ALTER (DROP COLUMN old, CHANGE
// col old ... NOT NULL) — a name-keyed comparison would inherit the dropped
// column's NOT NULL exemption and reinstall an impossible SET NULL
// constraint (#30282 review round 3).
func checkAlterSurvivingFkSetNull(cctx CompilerContext, tableName string, droppedFks map[string]bool, oldDef, newDef *plan.TableDef) error {
	if ddlReplayForTable(cctx.GetContext(), tableName) != nil {
		// historical-restore exception
		return nil
	}
	if len(newDef.Fkeys) == 0 {
		return nil
	}
	oldCols := make(map[uint64]*plan.ColDef, len(oldDef.Cols))
	for _, col := range oldDef.Cols {
		if col == nil {
			continue
		}
		oldCols[col.ColId] = col
	}
	id2col := make(map[uint64]*plan.ColDef, len(newDef.Cols))
	for _, col := range newDef.Cols {
		if col == nil {
			continue
		}
		id2col[col.ColId] = col
	}
	for _, fk := range newDef.Fkeys {
		if !fkHasSetNullAction(fk) {
			continue
		}
		if droppedFks[strings.ToLower(fk.Name)] {
			continue
		}
		for _, id := range fk.Cols {
			col, ok := id2col[id]
			if !ok || col == nil {
				continue
			}
			oldCol := oldCols[id]
			if col.GeneratedCol != nil && oldCol.GetGeneratedCol() == nil {
				return moerr.NewErrWrongFkOptionForGeneratedColumn(cctx.GetContext(), "SET NULL")
			}
			if !fkColumnNotNullable(col) || (oldCol != nil && fkColumnNotNullable(oldCol)) {
				continue
			}
			name := col.Name
			if col.OriginName != "" {
				name = col.OriginName
			}
			return moerr.NewErrFkColumnNotNull(cctx.GetContext(), name, fk.Name)
		}
	}
	return nil
}

func fkGeneratedColumnActionStatus(fkDef *plan.ForeignKeyDef) (disallowedGenClause string, mutatesStoredBase bool) {
	if fkDef == nil {
		return "", false
	}
	switch fkDef.OnUpdate {
	case plan.ForeignKeyDef_CASCADE:
		return "ON UPDATE CASCADE", true
	case plan.ForeignKeyDef_SET_NULL:
		return "SET NULL", true
	case plan.ForeignKeyDef_SET_DEFAULT:
		return "ON UPDATE SET DEFAULT", true
	}
	switch fkDef.OnDelete {
	case plan.ForeignKeyDef_SET_NULL:
		return "SET NULL", true
	case plan.ForeignKeyDef_SET_DEFAULT:
		return "ON DELETE SET DEFAULT", true
	case plan.ForeignKeyDef_CASCADE:
		return "", true
	}
	return "", false
}

// columnsBaseOfStoredGenerated returns a slice aligned with tableCols where
// result[i] is true iff tableCols[i] is referenced directly or transitively as
// a base column of a STORED generated column (including another STORED column
// feeding a downstream STORED column, e.g. pid -> VIRTUAL v -> STORED s1 -> STORED s2).
func columnsBaseOfStoredGenerated(tableCols []*plan.ColDef) []bool {
	baseOfStored := make([]bool, len(tableCols))
	for _, col := range tableCols {
		if col == nil || col.GeneratedCol == nil || !col.GeneratedCol.IsStored || col.GeneratedCol.Expr == nil {
			continue
		}
		for _, pos := range collectRefColPos(col.GeneratedCol.Expr) {
			if pos >= 0 && int(pos) < len(tableCols) {
				baseOfStored[pos] = true
			}
		}
	}
	for expanded := true; expanded; {
		expanded = false
		for i, col := range tableCols {
			if !baseOfStored[i] || col == nil || col.GeneratedCol == nil || col.GeneratedCol.Expr == nil {
				continue
			}
			for _, pos := range collectRefColPos(col.GeneratedCol.Expr) {
				if pos >= 0 && int(pos) < len(tableCols) && !baseOfStored[pos] {
					baseOfStored[pos], expanded = true, true
				}
			}
		}
	}
	return baseOfStored
}

// checkFkGeneratedColumns enforces MySQL 8.0.46 rules on child FKs touching
// generated columns: error 3104 on generated FK columns (except ON DELETE
// CASCADE/RESTRICT), and error 3192 (INPLACE) / 1215 (CREATE/COPY/forward) on
// any column feeding a STORED generated column (evaluated independently so a
// STORED column feeding another STORED column also rejects ON DELETE CASCADE).
func checkFkGeneratedColumns(gctx context.Context, tableCols []*plan.ColDef, fkDef *plan.ForeignKeyDef, fkColNames []string, inplaceAddFk bool) error {
	disallowedGenClause, mutatesStoredBase := fkGeneratedColumnActionStatus(fkDef)
	if disallowedGenClause == "" && !mutatesStoredBase {
		return nil
	}
	name2Idx := make(map[string]int, len(tableCols))
	for i, col := range tableCols {
		if col != nil {
			name2Idx[strings.ToLower(col.Name)] = i
		}
	}
	baseOfStored := columnsBaseOfStoredGenerated(tableCols)
	for _, colName := range fkColNames {
		idx, ok := name2Idx[strings.ToLower(colName)]
		if !ok || tableCols[idx] == nil {
			continue
		}
		if tableCols[idx].GeneratedCol != nil && disallowedGenClause != "" {
			return moerr.NewErrWrongFkOptionForGeneratedColumn(gctx, disallowedGenClause)
		}
		if mutatesStoredBase && baseOfStored[idx] {
			if inplaceAddFk {
				return moerr.NewErrCannotAddForeignBaseColStored(gctx)
			}
			return moerr.NewErrCannotAddForeign(gctx)
		}
	}
	return nil
}

// checkAlterSurvivingFkGeneratedColumns rejects an ALTER that newly turns a
// surviving mutating FK's child column into a generated column or a base column
// of a STORED generated column (MySQL 3104 / 1215), exempting pre-existing
// legacy violations by ColId identity and historical recovery replay.
func checkAlterSurvivingFkGeneratedColumns(cctx CompilerContext, tableName string, droppedFks map[string]bool, oldDef, newDef *plan.TableDef) error {
	if ddlReplayForTable(cctx.GetContext(), tableName) != nil || trustedForeignKeyLayoutRebuild(cctx.GetContext()) || len(newDef.Fkeys) == 0 {
		return nil
	}
	oldBase, newBase := columnsBaseOfStoredGenerated(oldDef.Cols), columnsBaseOfStoredGenerated(newDef.Cols)
	colIdxByID := func(cols []*plan.ColDef) map[uint64]int {
		m := make(map[uint64]int, len(cols))
		for i, c := range cols {
			if c != nil {
				m[c.ColId] = i
			}
		}
		return m
	}
	oldIdxByID, newIdxByID := colIdxByID(oldDef.Cols), colIdxByID(newDef.Cols)
	for _, fk := range newDef.Fkeys {
		if fk == nil || droppedFks[strings.ToLower(fk.Name)] {
			continue
		}
		disallowedGenClause, mutatesStoredBase := fkGeneratedColumnActionStatus(fk)
		if disallowedGenClause == "" && !mutatesStoredBase {
			continue
		}
		for _, id := range fk.Cols {
			newIdx, ok := newIdxByID[id]
			if !ok || newDef.Cols[newIdx] == nil {
				continue
			}
			newCol := newDef.Cols[newIdx]
			oldIdx, hasOld := oldIdxByID[id]
			if newCol.GeneratedCol != nil && disallowedGenClause != "" {
				if !hasOld || oldDef.Cols[oldIdx].GeneratedCol == nil {
					return moerr.NewErrWrongFkOptionForGeneratedColumn(cctx.GetContext(), disallowedGenClause)
				}
			}
			if mutatesStoredBase && newBase[newIdx] {
				if !hasOld || !oldBase[oldIdx] {
					return moerr.NewErrCannotAddForeign(cctx.GetContext())
				}
			}
		}
	}
	return nil
}

func checkForeignKeyColumns(ctx context.Context, fkData *FkData, parentTableDef *TableDef) error {
	// colId in parent table-> position in parent table
	columnIdPos := make(map[uint64]int)
	// columnName in parent table -> position in parent table
	columnNamePos := make(map[string]int)
	// 1. collect parent column info
	for i, col := range parentTableDef.Cols {
		columnIdPos[col.ColId] = i
		columnNamePos[col.Name] = i
	}

	// 2. check if the referred column does not exist in the parent table
	for _, colName := range fkData.ColsReferred.Cols {
		if _, exists := columnNamePos[colName]; !exists { // column exists in parent table
			return moerr.NewBadFieldErrorf(ctx, "internal error: column '%v' no exists in table '%v'", colName, fkData.ParentTableName)
		}
	}
	if err := checkFkVirtualGeneratedColumns(ctx, parentTableDef, fkData.ColsReferred.Cols); err != nil {
		return err
	}

	var indexName string
	var matched bool
	// An existing recorded key can be retained while physically rebuilding a
	// table, but an alternative selected after it disappears must be eligible.
	if fkData.preserveHistoricalPrefix {
		if name := fkData.Def.ReferencedIndexName; name != "" {
			indexName, matched = selectForeignKeyReferencedIndexWithPolicy(parentTableDef, fkData.ColsReferred.Cols, true, name)
		} else {
			indexName, matched = selectForeignKeyReferencedIndexWithPolicy(parentTableDef, fkData.ColsReferred.Cols, true)
		}
	}
	if !matched {
		indexName, matched = selectForeignKeyReferencedIndex(parentTableDef, fkData.ColsReferred.Cols)
	}
	if !matched {
		return moerr.NewInternalError(ctx, "failed to add the foreign key constraint")
	}

	matchCols := make([]uint64, len(fkData.ColsReferred.Cols))
	for i, referredColName := range fkData.ColsReferred.Cols {
		colID := parentTableDef.Cols[columnNamePos[referredColName]].ColId
		// a column stored as RuneX matches the CHAR / VARCHAR it stands for,
		// so a new table can reference a table created before the remap
		parentTyp := makeTypeByPlan2Type(parentTableDef.Cols[columnIdPos[colID]].Typ).DeclaredType()
		childTyp := makeTypeByPlan2Type(*fkData.ColTyps[i]).DeclaredType()
		if parentTyp.Oid != childTyp.Oid {
			family, mixed := foreignKeyMixedEndpointFamily(childTyp.Oid, parentTyp.Oid)
			// Only newly admitted mixed nonbinary text pairs need this guard.
			// Exact-type and binary-family admissions retain their existing rules.
			if !mixed || (family == types.T_char &&
				(childTyp.Charset != parentTyp.Charset || childTyp.CollationVersion != parentTyp.CollationVersion)) {
				return moerr.NewInternalErrorf(ctx, "type of reference column '%v' is not match for column '%v'", referredColName, fkData.Cols.Cols[i])
			}
		}
		matchCols[i] = colID
	}
	fkData.Def.ForeignCols = matchCols
	fkData.Def.ReferencedIndexName = indexName
	return nil
}

func checkFkVirtualGeneratedColumns(ctx context.Context, parentTableDef *TableDef, referredCols []string) error {
	for _, colName := range referredCols {
		colDef := FindColumn(parentTableDef.Cols, colName)
		if colDef == nil || colDef.GeneratedCol == nil || colDef.GeneratedCol.IsStored {
			continue
		}
		return moerr.NewInvalidInputf(ctx,
			"foreign key cannot reference virtual generated column '%s'",
			colDef.GetOriginCaseName())
	}
	return nil
}

// buildFkDataOfForwardRefer rebuilds the fk relationships based on
// the mo_catalog.mo_foreign_keys.
func buildFkDataOfForwardRefer(ctx CompilerContext,
	constraintName string, fkDefs []*FkReferDef, createTable *plan.CreateTable) (*FkData, error) {
	if len(fkDefs) == 0 {
		return nil, moerr.NewInternalError(ctx.GetContext(), "empty forward foreign key declaration")
	}
	_, childTableDef, err := ctx.Resolve(fkDefs[0].Db, fkDefs[0].Tbl, nil, nil)
	if err != nil {
		return nil, err
	}
	if childTableDef == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), fkDefs[0].Db, fkDefs[0].Tbl)
	}
	return BindForwardForeignKey(ctx.GetContext(), constraintName, fkDefs, childTableDef, createTable.TableDef)
}

// BindForwardForeignKey applies the same semantic rules to plan previews and
// execution-time definitions. Column IDs always come from the supplied owners.
func BindForwardForeignKey(ctx context.Context, constraintName string,
	fkDefs []*FkReferDef, childTableDef, parentTableDef *plan.TableDef) (*FkData, error) {
	if len(fkDefs) == 0 || childTableDef == nil || parentTableDef == nil {
		return nil, moerr.NewInternalError(ctx, "incomplete forward foreign key binding")
	}
	// Deferred rebinding must keep the structural boundary of fresh binding:
	// neither side of a foreign key may be partitioned, including the
	// execution-time rebinding of previously registered forward references.
	// Partitioning is a dual identity (see getForeignKeyData): the pointer
	// or the logical features.Partitioned flag on either side rejects, and
	// other FeatureFlag bits are not partitioning.
	if childTableDef.Partition != nil || features.IsPartitioned(childTableDef.FeatureFlag) ||
		parentTableDef.Partition != nil || features.IsPartitioned(parentTableDef.FeatureFlag) {
		return nil, moerr.NewErrForeignKeyOnPartitioned(ctx)
	}
	fkData := FkData{
		ParentTableName: parentTableDef.Name,
		Def: &plan.ForeignKeyDef{
			Name:                constraintName,
			Cols:                make([]uint64, len(fkDefs)),
			OnDelete:            convertIntoReferAction(fkDefs[0].OnDelete),
			OnUpdate:            convertIntoReferAction(fkDefs[0].OnUpdate),
			ForeignCols:         make([]uint64, len(fkDefs)),
			ReferencedIndexName: fkDefs[0].ReferencedIndexName,
			OnDeleteOrigin:      convertIntoReferActionOrigin(fkDefs[0].OnDeleteOrigin),
			OnUpdateOrigin:      convertIntoReferActionOrigin(fkDefs[0].OnUpdateOrigin),
		},
	}
	fkData.preserveHistoricalPrefix = trustedForeignKeyLayoutRebuild(ctx)
	if name := fkData.Def.ReferencedIndexName; name != "" {
		for _, existing := range childTableDef.Fkeys {
			if existing != nil && existing.Name == constraintName && existing.ReferencedIndexName == name {
				fkData.preserveHistoricalPrefix = true
				break
			}
		}
	}
	// 2. fill fkdata
	fkData.Cols = &plan.FkColName{
		Cols: make([]string, len(fkDefs)),
	}
	fkData.ColTyps = make(map[int]*plan.Type)

	name2ColDef := make(map[string]*ColDef)
	for _, def := range childTableDef.Cols {
		name2ColDef[def.Name] = def
	}
	// An unbound child may have changed since its catalog declaration.
	// Only trusted reconstruction of an existing FK layout is exempt.
	validateGenerated := fkHasSetNullAction(fkData.Def) && !trustedForeignKeyLayoutRebuild(ctx)
	for i, fkDef := range fkDefs {
		// Deferred catalog rows retain display spelling; table definitions use normalized column identity.
		if colDef, has := name2ColDef[strings.ToLower(fkDef.Col)]; has {
			if validateGenerated && colDef.GeneratedCol != nil {
				return nil, moerr.NewErrWrongFkOptionForGeneratedColumn(ctx, "SET NULL")
			}
			// column id from tableDef
			fkData.Def.Cols[i] = colDef.ColId
			// column name from tableDef
			fkData.Cols.Cols[i] = colDef.Name
			// column type from tableDef
			fkData.ColTyps[i] = &colDef.Typ
		} else {
			return nil, moerr.NewInternalErrorf(ctx, "column '%v' no exists in table '%v'", fkDef.Col, fkDefs[0].Tbl)
		}
	}

	fkData.ColsReferred = &plan.FkColName{
		Cols: make([]string, len(fkDefs)),
	}
	for i, def := range fkDefs {
		fkData.ColsReferred.Cols[i] = def.ReferCol
	}
	// Validate with normalized parent identity while retaining display spelling; Def remains shared for the selected IDs/index.
	validationData := fkData
	validationData.ColsReferred = &plan.FkColName{Cols: make([]string, len(fkDefs))}
	for i, def := range fkDefs {
		validationData.ColsReferred.Cols[i] = strings.ToLower(def.ReferCol)
	}

	// 3. check fk valid or not
	if err := checkForeignKeyColumns(ctx, &validationData, parentTableDef); err != nil {
		return nil, err
	}
	// #30282 forward-binding parity: an unresolved declaration admitted under
	// foreign_key_checks=0 over a NOT NULL child column must not bind when the
	// parent table is created either (MySQL error 1830); a SET NULL action
	// could never write NULL there.
	if err := checkFkSetNullColumnsRequireNullable(ctx, childTableDef.Cols, fkData.Def, fkData.Cols.Cols); err != nil {
		return nil, err
	}
	if !trustedForeignKeyLayoutRebuild(ctx) {
		if err := checkFkGeneratedColumns(ctx, childTableDef.Cols, fkData.Def, fkData.Cols.Cols, false); err != nil {
			return nil, err
		}
	}
	return &fkData, nil
}

var unitDurations = map[string]time.Duration{
	"second": time.Second,
	"minute": time.Minute,
	"hour":   time.Hour,
	"day":    time.Hour * 24,
	"week":   time.Hour * 24 * 7,
	"month":  time.Hour * 24 * 30,
}

func parseDuration(ctx context.Context, period uint64, unit string) (time.Duration, error) {
	unitDuration, ok := unitDurations[strings.ToLower(unit)]
	if !ok {
		return 0, moerr.NewInvalidArg(ctx, "time unit", unit)
	}
	seconds := period * uint64(unitDuration)
	return time.Duration(seconds), nil
}

func buildCreatePitr(stmt *tree.CreatePitr, ctx CompilerContext) (*Plan, error) {
	// only sys can create cluster level pitr
	currentAccount := ctx.GetAccountName()
	currentAccountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	if stmt.Level == tree.PITRLEVELCLUSTER && currentAccount != "sys" {
		return nil, moerr.NewInternalError(ctx.GetContext(), "only sys tenant can create cluster level pitr")
	}

	// only sys can create tenant level pitr for other tenant
	if stmt.Level == tree.PITRLEVELACCOUNT {
		if len(stmt.AccountName) > 0 && currentAccount != "sys" {
			return nil, moerr.NewInternalError(ctx.GetContext(), "only sys tenant can create tenant level pitr for other tenant")
		}
	}

	// Check PITR value range
	pitrVal := stmt.PitrValue
	if pitrVal <= 0 || pitrVal > 100 {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "invalid pitr value %d", pitrVal)
	}

	// Check if PITR unit is valid
	pitrUnit := strings.ToLower(stmt.PitrUnit)
	if pitrUnit != "h" && pitrUnit != "d" && pitrUnit != "mo" && pitrUnit != "y" {
		return nil, moerr.NewInternalErrorf(ctx.GetContext(), "invalid pitr unit %s", pitrUnit)
	}

	// check pitr exists or not
	if string(stmt.Name) == SYSMOCATALOGPITR {
		return nil, moerr.NewInternalError(ctx.GetContext(), "pitr name is reserved")
	}

	// Validate related objects according to PITR level
	var databaseId uint64
	var tableId uint64
	accountId := currentAccountId
	accountName := currentAccount
	switch stmt.Level {
	case tree.PITRLEVELACCOUNT:
		if len(stmt.AccountName) > 0 {
			accountIds, err := ctx.ResolveAccountIds([]string{string(stmt.AccountName)})
			if err != nil {
				return nil, err
			}
			if len(accountIds) == 0 {
				return nil, moerr.NewInternalError(ctx.GetContext(), "account "+string(stmt.AccountName)+" does not exist")
			}
			accountId = accountIds[len(accountIds)-1]
			accountName = string(stmt.AccountName)
		}
	case tree.PITRLEVELDATABASE:
		if !ctx.DatabaseExists(string(stmt.DatabaseName), nil) {
			return nil, moerr.NewInternalError(ctx.GetContext(), "database "+string(stmt.DatabaseName)+" does not exist")
		}
		databaseId, err = ctx.GetDatabaseId(string(stmt.DatabaseName), nil)
		if err != nil {
			return nil, err
		}
	case tree.PITRLEVELTABLE:
		if !ctx.DatabaseExists(string(stmt.DatabaseName), nil) {
			return nil, moerr.NewInternalError(ctx.GetContext(), "database "+string(stmt.DatabaseName)+" does not exist")
		}
		// PITR's frontend owner reads persistent mo_tables, not session aliases.
		objRef, tableDef, err := ctx.ResolveWithoutTemporaryAlias(string(stmt.DatabaseName), string(stmt.TableName), nil, nil)
		if err != nil {
			return nil, err
		}
		if objRef == nil || tableDef == nil {
			return nil, moerr.NewInternalError(ctx.GetContext(), "table "+string(stmt.DatabaseName)+"."+string(stmt.TableName)+" does not exist")
		}
		tableId = tableDef.TblId
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_PITR,
				Definition: &plan.DataDefinition_CreatePitr{
					CreatePitr: &plan.CreatePitr{
						IfNotExists:       stmt.IfNotExists,
						Name:              string(stmt.Name),
						Level:             int32(stmt.Level),
						AccountName:       accountName,
						DatabaseName:      string(stmt.DatabaseName),
						TableName:         string(stmt.TableName),
						PitrValue:         stmt.PitrValue,
						PitrUnit:          stmt.PitrUnit,
						DatabaseId:        databaseId,
						TableId:           tableId,
						AccountId:         accountId,
						CurrentAccountId:  currentAccountId,
						CurrentAccount:    currentAccount,
						OriginAccountName: len(stmt.AccountName) > 0,
					},
				},
			},
		},
	}, nil
}

func buildDropPitr(stmt *tree.DropPitr, ctx CompilerContext) (*Plan, error) {
	ddlType := plan.DataDefinition_DROP_PITR
	// Remove privilege check, no account ID validation

	// Build drop pitr plan
	dropPitr := &plan.DropPitr{
		IfExists: stmt.IfExists,
		Name:     string(stmt.Name),
	}

	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: ddlType,
				Definition: &plan.DataDefinition_DropPitr{
					DropPitr: dropPitr,
				},
			},
		},
	}, nil
}

func buildCreateCDC(stmt *tree.CreateCDC, ctx CompilerContext) (*Plan, error) {
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_CDC,
				Definition: &plan.DataDefinition_CreateCdc{
					CreateCdc: &plan.CreateCDC{
						IfNotExists: stmt.IfNotExists,
						TaskName:    string(stmt.TaskName),
						SourceUri:   stmt.SourceUri,
						SinkType:    stmt.SinkType,
						SinkUri:     stmt.SinkUri,
						Tables:      stmt.Tables,
						Option:      stmt.Option,
						UserName:    ctx.GetUserName(),
						AccountName: ctx.GetAccountName(),
						AccountId:   accountId,
					},
				},
			},
		},
	}, nil
}

func buildDropCDC(stmt *tree.DropCDC, ctx CompilerContext) (*Plan, error) {
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_CDC,
				Definition: &plan.DataDefinition_DropCdc{
					DropCdc: &plan.DropCDC{
						IfExists:  stmt.IfExists,
						AccountId: accountId,
						All:       stmt.Option.All,
						TaskName:  string(stmt.Option.TaskName),
					},
				},
			},
		},
	}, nil
}

// refuseUdfInBounds binds each bound of parts on its own with binder, which
// refuses user-defined functions, and returns that refusal. Any other error
// is left to the binding of the whole definition, which reports it.
func refuseUdfInBounds(binder *PartitionBinder, parts []*tree.Partition) (complete bool, err error) {
	complete = true
	var check func(exprs tree.Exprs) error
	check = func(exprs tree.Exprs) error {
		for _, expr := range exprs {
			switch e := expr.(type) {
			case *tree.MaxValue:
			case *tree.Tuple:
				if err := check(e.Exprs); err != nil {
					return err
				}
			default:
				if _, err := binder.BindExpr(e, 0, true); err != nil {
					complete = false
					if moerr.IsMoErrCode(err, moerr.ErrPartitionFunctionIsNotAllowed) {
						return err
					}
				}
			}
		}
		return nil
	}
	for _, part := range parts {
		if err := check(partitionBoundValues(part)); err != nil {
			return false, err
		}
	}
	return complete, nil
}

func constructAddedPartitionDefs(
	ctx CompilerContext,
	tableDef *plan.TableDef,
	clause *tree.AlterPartitionAddPartitionClause,
) ([]*plan.PartitionDef, error) {
	originTableStmt, err := parsers.ParseOneWithSQLMode(
		ctx.GetContext(),
		dialect.MYSQL,
		tableDef.Createsql,
		ctx.GetLowerCaseTableNames(),
		"PIPES_AS_CONCAT",
	)
	if err != nil {
		return nil, err
	}
	defer originTableStmt.Free()

	ct, ok := originTableStmt.(*tree.CreateTable)
	if !ok {
		return nil, moerr.NewNotSupportedNoCtx("unsupported ADD PARTITION not in create table")
	}
	if ct == nil || ct.PartitionOption == nil || ct.PartitionOption.PartBy == nil {
		return nil, moerr.NewNotSupportedNoCtx("Partition management on a not partitioned table is not possible")
	}

	switch ct.PartitionOption.PartBy.PType.(type) {
	case *tree.RangeType, *tree.ListType:
		originParts := ct.PartitionOption.Partitions
		newParts := clause.Partitions
		if len(newParts) == 0 {
			return nil, nil
		}

		merged := make([]*tree.Partition, 0, len(originParts)+len(newParts))
		merged = append(merged, originParts...)
		merged = append(merged, newParts...)

		combined := tree.NewPartitionOption(
			ct.PartitionOption.PartBy,
			ct.PartitionOption.SubPartBy,
			merged,
		)

		partBuilder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
		partBindCtx := NewBindContext(partBuilder, nil)
		nodeID := partBuilder.appendNode(&plan.Node{
			NodeType:    plan.Node_TABLE_SCAN,
			Stats:       nil,
			ObjRef:      nil,
			TableDef:    tableDef,
			BindingTags: []int32{partBuilder.genNewBindTag()},
		}, partBindCtx)
		if err := partBuilder.addBinding(nodeID, tree.AliasClause{}, partBindCtx, tableDef.DbName); err != nil {
			return nil, err
		}
		// The bounds this statement adds are new definitions: they call
		// built-in functions only. The stored definition they join may call
		// a user-defined function.
		boundsBinder := NewPartitionBinder(partBuilder, partBindCtx)
		var mixedNewBound bool
		boundsBinder.sysCtx = function.WithMixedBitIntegerBindingProbe(boundsBinder.sysCtx, &mixedNewBound)
		boundsProved, err := refuseUdfInBounds(boundsBinder, newParts)
		if err != nil {
			return nil, err
		}
		partitionBinder := NewPartitionBinder(partBuilder, partBindCtx)
		partitionBinder.stored = true
		var mixed bool
		partitionBinder.sysCtx = function.WithMixedBitIntegerBindingProbe(partitionBinder.sysCtx, &mixed)
		allDefs, err := partitionBinder.buildPartitionDefs(ctx.GetContext(), combined)
		if err != nil {
			return nil, err
		}
		originCnt := len(originParts)
		if originCnt > len(allDefs.PartitionDefs) {
			return nil, moerr.NewInternalError(ctx.GetContext(), "invalid partition definition state")
		}
		if mixed {
			// ADD keeps the existing physical predicates and materializes only
			// the suffix. Rebinding the key in a different numeric domain can
			// leave gaps or overlaps even when every individual predicate binds.
			proc := ctx.GetProcess()
			if proc == nil || !proc.GetPartitionService().Enabled() {
				return nil, moerr.NewInvalidInput(ctx.GetContext(), "cannot verify existing partition predicates for mixed BIT and signed integer ADD PARTITION")
			}
			meta, err := proc.GetPartitionService().GetPartitionMetadata(ctx.GetContext(), tableDef.TblId, proc.GetTxnOperator())
			if err != nil {
				return nil, err
			}
			matchesPrefix := func(rebound *plan.Partition) bool {
				if len(meta.Partitions) != originCnt || len(rebound.GetPartitionDefs()) != len(merged) {
					return false
				}
				for i, physical := range meta.Partitions {
					expr := rebound.PartitionDefs[i].GetDef()
					if !strings.EqualFold(physical.Name, originParts[i].Name.String()) ||
						physical.Expr == nil || expr == nil || !sameTableDumpBoundExpression(physical.Expr, expr) {
						return false
					}
				}
				return true
			}
			if !matchesPrefix(allDefs) {
				// The immediately preceding BIT coercion rule is a valid
				// alternative only if it independently reproduces *every*
				// stored prefix predicate. Do not change a newly authored
				// mixed bound to make that historical proof succeed.
				legacyBinder := NewPartitionBinder(partBuilder, partBindCtx)
				legacyBinder.stored = true
				legacyBinder.sysCtx = function.WithLegacyMixedBitIntegerBinding(legacyBinder.sysCtx)
				legacy, legacyErr := legacyBinder.buildPartitionDefs(ctx.GetContext(), combined)
				if !boundsProved || mixedNewBound || legacyErr != nil || !matchesPrefix(legacy) {
					return nil, moerr.NewInvalidInput(ctx.GetContext(), "cannot preserve existing partition predicates for mixed BIT and signed integer ADD PARTITION")
				}
				allDefs = legacy
			}
		}
		return allDefs.PartitionDefs[originCnt:], nil
	default:
		return nil, moerr.NewNotSupportedNoCtx("unsupported partition method in ADD PARTITION")
	}
}

// validateWriteFilePattern validates the WRITE_FILE_PATTERN option that makes an
// external table writable, plus the column restrictions writability implies.
// No-op for read-only external tables (option absent). tableDef may be nil when
// only the param-level options need checking.
// effectiveWriteCompression applies GetCompressType, the detector the read
// path uses, over several paths: an explicit non-auto compression wins,
// otherwise the first path whose name implies compression decides. Returns the
// effective type and whether it is compressed. Sharing the detector keeps
// write validation from accepting a pattern the read path would decompress.
func effectiveWriteCompression(comp string, paths ...string) (string, bool) {
	comp = strings.TrimSpace(comp)
	if comp != "" && !strings.EqualFold(comp, tree.AUTO) {
		eff := GetCompressType(comp, "")
		return eff, eff != tree.NOCOMPRESS
	}
	for _, p := range paths {
		if eff := GetCompressType("", p); eff != tree.NOCOMPRESS {
			return eff, true
		}
	}
	return tree.NOCOMPRESS, false
}

func validateWriteFilePattern(ctx context.Context, param *tree.ExternParam, tableDef *TableDef) error {
	pattern, ok := GetWriteFilePattern(param)
	if !ok {
		return nil
	}
	if !strings.HasPrefix(pattern, "stage://") {
		return moerr.NewBadConfigf(ctx, "WRITE_FILE_PATTERN must be a stage:// path, got '%s'", pattern)
	}
	// Duplicate option keys would let validation inspect a different value than
	// the one the read-side init later keeps (it walks the whole slice, last
	// wins) — so a table could validate as csv and run as parquet.
	if err := rejectDuplicateKeys(ctx, param.Option,
		[]string{"format", "jsondata", "compression", "filepath", ExternalWriteFilePatternKey}); err != nil {
		return err
	}
	// The writer streams plain bytes; the read path decompresses based on the
	// COMPRESSION option (or, when unset/auto, the file suffix), so any
	// effective compression — from the option, the read FILEPATH glob, or the
	// write pattern itself — would make the produced files unreadable.
	comp := param.CompressType
	if comp == "" {
		comp = getRawOption(param.Option, "compression")
	}
	if eff, compressed := effectiveWriteCompression(comp, getRawOption(param.Option, "filepath"), pattern); compressed {
		return moerr.NewBadConfigf(ctx, "writable external table does not support compression (effective '%s'); the writer emits uncompressed files", eff)
	}
	format := strings.ToLower(param.Format)
	if format == "" {
		format = strings.ToLower(getRawOption(param.Option, "format"))
	}
	if format != tree.CSV && format != tree.JSONLINE {
		return moerr.NewBadConfigf(ctx, "writable external table only supports csv and jsonline formats, got '%s'", format)
	}
	if format == tree.JSONLINE {
		jsondata := strings.ToLower(param.JsonData)
		if jsondata == "" {
			jsondata = strings.ToLower(getRawOption(param.Option, "jsondata"))
		}
		// The writer emits one JSON object per line; jsondata='array' tables would
		// not be able to read back their own output.
		if jsondata == tree.ARRAY {
			return moerr.NewBadConfig(ctx, "writable external table does not support jsondata 'array', use 'object'")
		}
		// JSON strings have no enclosure mechanism: a printable line terminator
		// occurring inside a value would split the record on readback. \n and
		// \r\n are safe because the JSON encoder \u-escapes control characters.
		if param.Tail != nil && param.Tail.Lines != nil && param.Tail.Lines.TerminatedBy != nil {
			if v := param.Tail.Lines.TerminatedBy.Value; v != "" && v != "\n" && v != "\r\n" {
				return moerr.NewBadConfig(ctx, "writable external table with format 'jsonline' only supports LINES TERMINATED BY '\\n' or '\\r\\n'")
			}
		}
		// COMMENT is unsafe for jsonline: the reader matches the marker against the
		// raw line prefix before LINES STARTING BY is consumed, but every jsonline
		// record deterministically begins with LINES STARTING BY + '{' and JSON has
		// no enclosure mechanism to hide it. A marker such as '{' would skip every
		// row the writer produced, so reject COMMENT on writable jsonline tables.
		if GetCSVComment(param) != "" {
			return moerr.NewBadConfig(ctx, "writable external table with format 'jsonline' does not support the COMMENT option")
		}
	}
	if format == tree.CSV {
		if err := validateWritableComment(ctx, param); err != nil {
			return err
		}
	}
	// Dry-run the pattern against a fixed timestamp to reject bad directives at DDL time.
	if _, err := externalwrite.ExpandFilePattern(pattern, time.Unix(0, 0).UTC()); err != nil {
		return err
	}
	// Every parallel pipeline owns one writer and expands the pattern against the
	// same statement timestamp, so without a per-writer-unique directive all
	// pipelines would open the identical path and clobber each other.
	if !externalwrite.PatternHasUniqueDirective(pattern) {
		return moerr.NewBadConfigf(ctx, "WRITE_FILE_PATTERN must contain a %%U or %%<n>N directive so parallel writers produce distinct files, got '%s'", pattern)
	}
	// Reject FIELDS/LINES combinations the writer cannot make round-trip.
	if param.Tail != nil {
		if err := validateWritableEscape(ctx, param.Tail); err != nil {
			return err
		}
		// The reader skips IGNORE N LINES per file, but the writer emits no
		// header lines, so real data rows would be discarded on readback.
		if param.Tail.IgnoredLines > 0 {
			return moerr.NewBadConfig(ctx, "writable external table does not support IGNORE ... LINES")
		}
	}
	if tableDef != nil {
		for _, col := range tableDef.Cols {
			// Hidden/synthetic columns (e.g. the fake-PK column added to tables
			// without a primary key) are never written to the output file.
			if col.Hidden {
				continue
			}
			// AUTO_INCREMENT values are generated by the PreInsert operator, which
			// the minimal external-insert plan does not run.
			if col.Typ.AutoIncr {
				return moerr.NewBadConfigf(ctx, "writable external table does not support AUTO_INCREMENT column '%s'", col.Name)
			}
			// Generated columns are recomputed (and explicit writes rejected) only
			// by the normal insert/load binders. The external INSERT/LOAD path uses
			// the minimal legacy builder, which neither filters nor recomputes them,
			// so a generated column would store arbitrary or NULL/default values.
			if col.GeneratedCol != nil {
				return moerr.NewBadConfigf(ctx, "writable external table does not support generated column '%s'", col.Name)
			}
			// Binary payloads cannot round-trip through JSON strings: bit bytes
			// >= 0x80 are invalid UTF-8, and binary/varbinary/blob would need a
			// base64 encoding the jsonline READER does not decode.
			if format == tree.JSONLINE {
				switch types.T(col.Typ.Id) {
				case types.T_bit, types.T_binary, types.T_varbinary, types.T_blob:
					return moerr.NewBadConfigf(ctx, "writable external table with format 'jsonline' does not support %s column '%s'",
						strings.ToLower(types.T(col.Typ.Id).String()), col.Name)
				}
			}
		}
	}
	return nil
}

// validateWritableComment rejects CSV COMMENT markers the writer cannot make
// round-trip. The reader skips a line whose RAW prefix (before unquoting)
// matches the marker, so the writer must never produce such a line. The writer
// guards a non-NULL, unenclosed first field by enclosing it (the line then
// begins with the enclosure byte), but three structural cases cannot be guarded
// that way and are rejected here:
//
//  1. LINES STARTING BY: the marker is matched on the raw prefix BEFORE the
//     starting-by prefix is consumed, so a marker contained in that fixed prefix
//     (e.g. COMMENT 'REM' with LINES STARTING BY 'REM:') skips every row. COMMENT
//     and LINES STARTING BY are therefore mutually exclusive for writable tables.
//  2. The enclosure byte: a first field that must be enclosed (or the writer's
//     own guard) makes the line begin with the enclosure byte, so a marker that
//     begins with it would skip those rows. Enclosing cannot help — it is the
//     collision. Reject a marker whose first byte is the enclosure byte.
//  3. The escape byte: the writer escapes the (unenclosed) first field, so a
//     value can be written starting with the escape byte (e.g. a doubled escape),
//     which a marker beginning with that byte would skip. Reject it too.
//  4. The field terminator: an empty first field makes the line begin with the
//     terminator, so a marker beginning with it would skip such rows. Reject it.
//  5. The NULL sentinel: a NULL first column is written verbatim as `\N` (it
//     cannot be enclosed without reading back as the string), so a marker that is
//     a prefix of `\N` (or vice-versa) skips every row with a leading NULL. The
//     sentinel uses a literal backslash regardless of the configured escape, so
//     this is checked independently of rule 3.
func validateWritableComment(ctx context.Context, param *tree.ExternParam) error {
	comment := GetCSVComment(param)
	if comment == "" {
		return nil
	}
	var fields *tree.Fields
	if param.Tail != nil {
		if param.Tail.Lines != nil && param.Tail.Lines.StartingBy != "" {
			return moerr.NewBadConfig(ctx, "writable external table does not support COMMENT together with LINES STARTING BY")
		}
		fields = param.Tail.Fields
	}
	enclosed := byte('"')
	if fields != nil && fields.EnclosedBy != nil && fields.EnclosedBy.Value != 0 {
		enclosed = fields.EnclosedBy.Value
	}
	if comment[0] == enclosed {
		return moerr.NewBadConfigf(ctx, "writable external table COMMENT must not start with the enclosure byte '%c'", enclosed)
	}
	// Escape byte: default '\\'; an explicit empty FIELDS ESCAPED BY disables it.
	escape := byte('\\')
	if fields != nil && fields.EscapedBy != nil {
		escape = fields.EscapedBy.Value // 0 means escaping disabled
	}
	if escape != 0 && comment[0] == escape {
		return moerr.NewBadConfigf(ctx, "writable external table COMMENT must not start with the escape byte '%c'", escape)
	}
	// Field terminator: default ','; an empty first field starts the line with it.
	fieldTerm := ","
	if fields != nil && fields.Terminated != nil && fields.Terminated.Value != "" {
		fieldTerm = fields.Terminated.Value
	}
	if comment[0] == fieldTerm[0] {
		return moerr.NewBadConfigf(ctx, "writable external table COMMENT must not start with the field terminator byte '%c'", fieldTerm[0])
	}
	csvNull := `\N`
	if strings.HasPrefix(comment, csvNull) || strings.HasPrefix(csvNull, comment) {
		return moerr.NewBadConfig(ctx, "writable external table COMMENT must not collide with the NULL sentinel \\N")
	}
	return nil
}

// validateWritableEscape checks that the FIELDS/LINES configuration can
// round-trip through the writer + reader pair.
//
// Escape: the writer escapes by doubling the character, and the reader
// unescapes E-sequences in BOTH quoted and unquoted fields, so a custom escape
// must not collide with bytes the reader treats specially. An empty FIELDS
// ESCAPED BY
// (escaping disabled) is allowed; the writer disables escaping too. Note: with
// any non-'\\' escape (including disabled), a string whose content is exactly
// `\N` reads back as NULL — the reader matches the null sentinel after
// unescaping and only exempts it for the default backslash.
//
// Enclosure: values containing structural bytes are written enclosed
// (OPTIONALLY ENCLOSED semantics), which requires the enclosure byte itself
// to be distinguishable from the terminators — no quoting discipline can fix
// an enclosure byte that also begins a field or record boundary.
func validateWritableEscape(ctx context.Context, tail *tree.TailParameter) error {
	f := tail.Fields

	fieldTerm := ","
	enclosed := byte('"')
	var esc byte = '\\'
	if f != nil {
		if f.Terminated != nil && f.Terminated.Value != "" {
			fieldTerm = f.Terminated.Value
		}
		if f.EnclosedBy != nil && f.EnclosedBy.Value != 0 {
			enclosed = f.EnclosedBy.Value
		}
		if f.EscapedBy != nil {
			esc = f.EscapedBy.Value // 0 = escaping disabled
		}
	}
	lineTerm := "\n"
	startingBy := ""
	if l := tail.Lines; l != nil {
		if l.TerminatedBy != nil && l.TerminatedBy.Value != "" {
			lineTerm = l.TerminatedBy.Value
		}
		startingBy = l.StartingBy
	}

	// The CSV reader rejects a field terminator whose first byte is a quote,
	// CR, LF or NUL (csvparser.validDelim / NewCSVParser), so such a table
	// could be created and written but never read back.
	if b := fieldTerm[0]; b == 0 || b == '"' || b == '\r' || b == '\n' {
		return moerr.NewBadConfig(ctx, "writable external table FIELDS TERMINATED BY cannot start with a quote, CR, LF or NUL byte")
	}

	// The escape/enclosure conflict applies to the DEFAULT backslash escape
	// too: ENCLOSED BY '\\' with the default escape makes the tokenizer's
	// doubled-delimiter collapse and the unescaper both consume the same
	// bytes, corrupting values on readback.
	if esc != 0 && esc == enclosed {
		return moerr.NewBadConfigf(ctx, "writable external table cannot use FIELDS ESCAPED BY '%c': it conflicts with the enclosure character", esc)
	}
	if esc != 0 && esc != '\\' {
		// The reader's unescaper maps E+{0,b,n,r,t,Z} to control characters, so a
		// doubled escape (E E) would decode to a control char instead of E itself.
		if strings.IndexByte("0bnrtZ", esc) >= 0 {
			return moerr.NewBadConfigf(ctx, "writable external table cannot use FIELDS ESCAPED BY '%c': the reader maps '%c'-sequences to control characters", esc, esc)
		}
		// Control bytes as the escape would collide with the writer's own
		// E+'r' CR encoding and the reader's record handling.
		if esc < 0x20 || esc == 0x7f {
			return moerr.NewBadConfig(ctx, "writable external table cannot use a control character as FIELDS ESCAPED BY")
		}
		for _, s := range []string{fieldTerm, lineTerm, startingBy} {
			if strings.IndexByte(s, esc) >= 0 {
				return moerr.NewBadConfigf(ctx, "writable external table cannot use FIELDS ESCAPED BY '%c': it occurs in a field/line terminator or LINES STARTING BY", esc)
			}
		}
	}

	// The writer encloses values containing structural bytes; the enclosure
	// byte must not itself be part of a terminator or the record prefix.
	for _, s := range []string{fieldTerm, lineTerm, startingBy} {
		if strings.IndexByte(s, enclosed) >= 0 {
			return moerr.NewBadConfigf(ctx, "writable external table cannot use ENCLOSED BY '%c': it occurs in a field/line terminator or LINES STARTING BY", enclosed)
		}
	}
	return nil
}

// validateAndSetHivePartitionOptions parses and validates hive_partitioning options from the DDL,
// normalizes partition column names, extracts column types, and strips hive keys from Option[].
func validateAndSetHivePartitionOptions(ctx context.Context, proc *process.Process, stmt *tree.CreateTable, createTable *plan.CreateTable) error {
	raw := stmt.Param.Option

	if err := rejectDuplicateKeys(ctx, raw, []string{"hive_partitioning", "hive_partition_columns"}); err != nil {
		return err
	}

	hiveEnabled, hiveCols, err := parseHiveOptionsFromRawOptions(ctx, raw)
	if err != nil {
		return err
	}
	if !hiveEnabled {
		return nil
	}

	if err := rejectDuplicateKeys(ctx, raw, []string{"format", "filepath"}); err != nil {
		return err
	}

	rawFormat := strings.ToLower(getRawOption(raw, "format"))
	if rawFormat != "parquet" {
		return moerr.NewBadConfigf(ctx, "hive_partitioning currently only supports format='parquet', got '%s'", rawFormat)
	}

	rawFilepath := getRawOption(raw, "filepath")
	if len(stmt.Param.StageName) != 0 {
		return moerr.NewBadConfig(ctx, "hive_partitioning does not support stage external tables")
	}

	infer := len(hiveCols) == 0 || (len(hiveCols) == 1 && strings.EqualFold(strings.TrimSpace(hiveCols[0]), "auto"))
	stagePath := strings.HasPrefix(rawFilepath, "stage://")
	if stagePath || infer {
		scoped := *stmt.Param
		scoped.Ctx = process.SQLFileAccessContext(ctx, proc)
		if stagePath {
			if stmt.Param.ScanType != tree.INFILE {
				return moerr.NewBadConfig(ctx, "Hive Stage paths require INFILE")
			}
			owner, err := defines.GetAccountId(ctx)
			if err != nil {
				return err
			}
			scoped.HiveStageAccountID = &owner
			scoped.HivePartitioning = true
			if err = InitInfileOrStageParam(&scoped, proc); err != nil {
				return err
			}
			stmt.Param.HiveStageAccountID = &owner
			createTable.TableDef.FeatureFlag |= features.HiveStageExternal
		} else {
			prepareHiveInferenceParam(stmt.Param, raw)
			scoped.ExParamConst = stmt.Param.ExParamConst
			scoped.S3Param = stmt.Param.S3Param
		}
		if err := AuthorizeExternalFileAccess(&scoped, proc); err != nil {
			return err
		}
		if infer {
			hiveCols, err = inferHivePartitionColumns(scoped.Ctx, &scoped)
			if err != nil {
				return err
			}
		}
	}

	normalized := make([]string, 0, len(hiveCols))
	colTypes := make([]tree.HivePartColType, 0, len(hiveCols))
	seen := make(map[string]bool)
	for _, pc := range hiveCols {
		col := findColInTableDefCaseInsensitive(createTable.TableDef.Cols, pc)
		if col == nil {
			return moerr.NewBadConfigf(ctx, "partition column '%s' not found in table columns", pc)
		}
		if col.Hidden {
			return moerr.NewBadConfigf(ctx, "partition column '%s' cannot be a hidden column", pc)
		}
		if col.GeneratedCol != nil {
			return moerr.NewBadConfigf(ctx, "partition column '%s' cannot be a generated column", pc)
		}
		typId := types.T(col.Typ.Id)
		if typId.IsArray() {
			// IsArrayRelate covers all six vector types: a vector can never
			// round-trip through a `col=value` path component, so the rejection
			// applies to the narrow types exactly as it does to vecf32/vecf64.
			return moerr.NewBadConfigf(ctx, "partition column '%s' cannot be a VECTOR type", pc)
		}
		if typId.IsLowPrecisionFloat() {
			return moerr.NewBadConfigf(ctx, "partition column '%s' cannot be a %s type", pc, typId)
		}
		canonical := strings.ToLower(col.Name)
		if seen[canonical] {
			return moerr.NewBadConfigf(ctx, "duplicate partition column '%s'", pc)
		}
		seen[canonical] = true
		normalized = append(normalized, canonical)

		nullable := true
		if col.Default != nil {
			nullable = col.Default.NullAbility
		}
		colTypes = append(colTypes, tree.HivePartColType{
			Id:          col.Typ.Id,
			Width:       col.Typ.Width,
			Scale:       col.Typ.Scale,
			Enumvalues:  col.Typ.Enumvalues,
			Charset:     col.Typ.Charset,
			NullAbility: nullable,
		})
	}

	stmt.Param.HivePartitioning = true
	stmt.Param.HivePartitionCols = normalized
	stmt.Param.HivePartitionColTypes = colTypes
	stmt.Param.Option = stripHiveOptionKeys(stmt.Param.Option)
	return nil
}

func prepareHiveInferenceParam(param *tree.ExternParam, options []string) {
	if param.Filepath == "" {
		param.Filepath = getRawOption(options, "filepath")
	}
	if param.Format == "" {
		param.Format = strings.ToLower(getRawOption(options, "format"))
	}
	if param.ScanType != tree.S3 {
		return
	}
	if param.S3Param == nil {
		param.S3Param = &tree.S3Parameter{}
	}
	if param.S3Param.Endpoint == "" {
		param.S3Param.Endpoint = getRawOption(options, "endpoint")
	}
	if param.S3Param.Region == "" {
		param.S3Param.Region = getRawOption(options, "region")
	}
	if param.S3Param.APIKey == "" {
		param.S3Param.APIKey = getRawOption(options, "access_key_id")
	}
	if param.S3Param.APISecret == "" {
		param.S3Param.APISecret = getRawOption(options, "secret_access_key")
	}
	if param.S3Param.Bucket == "" {
		param.S3Param.Bucket = getRawOption(options, "bucket")
	}
	if param.S3Param.Provider == "" {
		param.S3Param.Provider = getRawOption(options, "provider")
	}
	if param.S3Param.RoleArn == "" {
		param.S3Param.RoleArn = getRawOption(options, "role_arn")
	}
	if param.S3Param.ExternalId == "" {
		param.S3Param.ExternalId = getRawOption(options, "external_id")
	}
}

const (
	hivePartitionInferMaxDepth      = 16
	hivePartitionInferMaxListCalls  = 64
	hivePartitionInferMaxSampleDirs = 64
)

func inferHivePartitionColumns(ctx context.Context, param *tree.ExternParam) ([]string, error) {
	basePath := normalizeHiveInferPath(param.Filepath)
	listDir, closeListDir, err := newHiveInferListDir(param, basePath)
	if err != nil {
		return nil, err
	}
	defer closeListDir()

	currentPrefixes := []string{basePath}
	inferred := make([]string, 0)
	listCalls := 0
	for depth := 0; depth < hivePartitionInferMaxDepth && len(currentPrefixes) > 0; depth++ {
		var levelKey string
		nextPrefixes := make([]string, 0)
		for _, prefix := range currentPrefixes {
			listCalls++
			if listCalls > hivePartitionInferMaxListCalls {
				return nil, moerr.NewBadConfigf(ctx,
					"hive partition auto inference exceeded %d List calls; specify hive_partition_columns explicitly",
					hivePartitionInferMaxListCalls)
			}
			for entry, err := range listDir(ctx, prefix) {
				if err != nil {
					return nil, moerr.NewBadConfigf(ctx,
						"hive partition auto inference failed to list '%s': %v; specify hive_partition_columns explicitly",
						prefix, err)
				}
				if entry == nil || !entry.IsDir || isHiveInferHidden(entry.Name) {
					continue
				}
				key, isHive, err := parseHiveInferSegmentKey(entry.Name)
				if err != nil {
					return nil, err
				}
				if !isHive {
					continue
				}
				if levelKey == "" {
					levelKey = key
				} else if levelKey != key {
					return nil, moerr.NewBadConfigf(ctx,
						"hive partition auto inference found mixed keys '%s' and '%s' at the same level; specify hive_partition_columns explicitly",
						levelKey, key)
				}
				if len(nextPrefixes) < hivePartitionInferMaxSampleDirs {
					nextPrefixes = append(nextPrefixes, path.Join(prefix, entry.Name))
				}
			}
			if len(nextPrefixes) >= hivePartitionInferMaxSampleDirs {
				break
			}
		}
		if levelKey == "" {
			break
		}
		inferred = append(inferred, levelKey)
		currentPrefixes = nextPrefixes
	}
	if len(inferred) == 0 {
		return nil, moerr.NewBadConfig(ctx,
			"hive partition auto inference found no hive-style partition directories; specify hive_partition_columns explicitly")
	}
	return inferred, nil
}

type hiveInferListDirFunc func(ctx context.Context, prefix string) iter.Seq2[*fileservice.DirEntry, error]

// newHiveInferListDir returns the func that lists a directory under basePath and the func
// that closes the file service it holds.
func newHiveInferListDir(param *tree.ExternParam, basePath string) (hiveInferListDirFunc, func(), error) {
	if param.ScanType == tree.S3 {
		fs, baseReadPath, err := GetForETLWithType(param, basePath)
		if err != nil {
			return nil, nil, err
		}
		return func(ctx context.Context, prefix string) iter.Seq2[*fileservice.DirEntry, error] {
				return fs.List(ctx, deriveHiveInferReadPath(basePath, baseReadPath, prefix))
			}, func() {
				CloseETLWithType(param, basePath, fs)
			}, nil
	}
	return func(ctx context.Context, prefix string) iter.Seq2[*fileservice.DirEntry, error] {
		return func(yield func(*fileservice.DirEntry, error) bool) {
			fs, readPath, err := GetForETLWithType(param, prefix)
			if err != nil {
				yield(nil, err)
				return
			}
			defer CloseETLWithType(param, prefix, fs)
			for entry, err := range fs.List(ctx, readPath) {
				if !yield(entry, err) {
					return
				}
			}
		}
	}, func() {}, nil
}

func normalizeHiveInferPath(p string) string {
	p = strings.TrimSpace(p)
	if strings.HasPrefix(p, "etl:") {
		return path.Clean(p)
	}
	if strings.Contains(p, fileservice.ServiceNameSeparator) {
		return path.Clean(p)
	}
	return path.Clean("/" + p)
}

func deriveHiveInferReadPath(basePath, baseReadPath, prefix string) string {
	prefix = normalizeHiveInferPath(prefix)
	if prefix == basePath {
		return baseReadPath
	}
	if !strings.HasPrefix(prefix, basePath+"/") {
		return prefix
	}
	rel := strings.TrimPrefix(prefix, basePath+"/")
	if rel == "" {
		return baseReadPath
	}
	if baseReadPath == "" || baseReadPath == "." {
		return rel
	}
	return path.Join(baseReadPath, rel)
}

func parseHiveInferSegmentKey(segment string) (string, bool, error) {
	idx := strings.IndexByte(segment, '=')
	if idx <= 0 {
		return "", false, nil
	}
	key := segment[:idx]
	if key == "." || key == ".." {
		return "", true, moerr.NewBadConfigf(context.Background(),
			"invalid hive partition key '%s' during auto inference", key)
	}
	for _, r := range key {
		if r != '_' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') {
			return "", true, moerr.NewBadConfigf(context.Background(),
				"invalid hive partition key '%s' during auto inference", key)
		}
	}
	return strings.ToLower(key), true, nil
}

func isHiveInferHidden(name string) bool {
	return len(name) > 0 && (name[0] == '.' || name[0] == '_')
}

func parseHiveOptionsFromRawOptions(ctx context.Context, options []string) (enabled bool, cols []string, err error) {
	var hiveVal string
	var colsVal string
	for i := 0; i < len(options); i += 2 {
		key := strings.ToLower(options[i])
		switch key {
		case "hive_partitioning":
			hiveVal = strings.ToLower(options[i+1])
		case "hive_partition_columns":
			colsVal = options[i+1]
		}
	}
	if hiveVal == "" {
		if strings.TrimSpace(colsVal) != "" {
			return false, nil, moerr.NewBadConfig(ctx, "hive_partition_columns requires hive_partitioning='true'")
		}
		return false, nil, nil
	}
	if hiveVal != "true" && hiveVal != "false" {
		return false, nil, moerr.NewBadConfigf(ctx, "hive_partitioning must be 'true' or 'false', got '%s'", hiveVal)
	}
	if hiveVal == "false" {
		if strings.TrimSpace(colsVal) != "" {
			return false, nil, moerr.NewBadConfig(ctx, "hive_partition_columns requires hive_partitioning='true'")
		}
		return false, nil, nil
	}
	if colsVal == "" {
		return true, nil, nil
	}
	parts := strings.Split(colsVal, ",")
	cols = make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			cols = append(cols, p)
		}
	}
	return true, cols, nil
}

func rejectDuplicateKeys(ctx context.Context, options []string, keys []string) error {
	keySet := make(map[string]bool, len(keys))
	for _, k := range keys {
		keySet[k] = true
	}
	seen := make(map[string]bool)
	for i := 0; i < len(options); i += 2 {
		key := strings.ToLower(options[i])
		if !keySet[key] {
			continue
		}
		if seen[key] {
			return moerr.NewBadConfigf(ctx, "duplicate option key '%s'", key)
		}
		seen[key] = true
	}
	return nil
}

func getRawOption(options []string, key string) string {
	for i := 0; i < len(options); i += 2 {
		if strings.ToLower(options[i]) == key {
			return options[i+1]
		}
	}
	return ""
}

func stripHiveOptionKeys(opt []string) []string {
	out := make([]string, 0, len(opt))
	for i := 0; i < len(opt); i += 2 {
		key := strings.ToLower(opt[i])
		if key == "hive_partitioning" || key == "hive_partition_columns" {
			continue
		}
		out = append(out, opt[i], opt[i+1])
	}
	return out
}

func findColInTableDefCaseInsensitive(cols []*plan.ColDef, name string) *plan.ColDef {
	lower := strings.ToLower(name)
	for _, col := range cols {
		if strings.ToLower(col.Name) == lower {
			return col
		}
	}
	return nil
}

// MySQL materializes integer function results as INT when their display length
// is below nine. Keep this separate from DIV's 64-bit evaluation domain.
func decimalDivSchemaType(typ plan.Type, provenance OutputColumnProvenance) plan.Type {
	if provenance.DecimalDivDisplayLength == 0 {
		return typ
	}
	switch types.T(typ.Id) {
	case types.T_int64:
		if provenance.DecimalDivDisplayLength < 9 {
			typ.Id = int32(types.T_int32)
			typ.Width = 32
		} else {
			typ.Width = 64
		}
	case types.T_uint64:
		if provenance.DecimalDivDisplayLength < 9 {
			typ.Id = int32(types.T_uint32)
			typ.Width = 32
		} else {
			typ.Width = 64
		}
	default:
		return typ
	}
	typ.Scale = -1
	return typ
}
